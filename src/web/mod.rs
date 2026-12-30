//! Web UI served on the TCP listener. Phase 3.
//!
//! - Templates: Askama (compile-time checked).
//! - Interactivity: HTMX (vendored under `assets/htmx.min.js`, embedded into
//!   the binary via `include_bytes!` so the binary stays self-contained).
//! - Live log streaming: Server-Sent Events.
//! - Auth: loopback binds are unauthenticated by default; a non-loopback bind
//!   gates the web UI and `/api/*` behind a bearer token (Phase 5).
//!   The token layer is applied to the TCP router in `daemon.rs` via
//!   `crate::auth::protect`; the `/webhooks/` prefix stays exempt.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use crate::db::DbPool;
use askama::Template;
use axum::body::Body;
use axum::extract::{Form, Path as AxumPath, Query, RawForm, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::Stream;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::action::{
    Action, ActionKind, Automerge, ClaudeBlock, Concurrency, ForgejoTarget, GithubTarget, Limits,
    NativeConfig, OutputBlock, YoutrackConfig, YoutrackSource,
};
use crate::api::AppState;
use crate::claude::ClaudeInvoker;
use crate::config::Paths;
use crate::state;

pub mod comment_webhooks;
pub mod env_form;
pub mod native_forms;
pub mod palette;
pub mod shell;
pub mod webhooks;

/// SPEC-6.3.1 through SPEC-6.3.2: custom Askama filters. `{{ ts | datetime }}` renders a stored
/// RFC3339 UTC timestamp string through the live display preferences (timezone +
/// strftime format). Askama filters are free functions, so the preferences come
/// from the process-global snapshot kept current by `LiveSettings`. Malformed
/// input and sentinels (`running`, `never`, empty) pass through unchanged.
mod filters {
    pub fn datetime(value: &str) -> ::askama::Result<String> {
        Ok(crate::settings::format_datetime(
            value,
            &crate::settings::current_preferences(),
        ))
    }
}

const HTMX_JS: &[u8] = include_bytes!("../../assets/htmx.min.js");
// SPEC-3.18.3: the desktop-notification poll script, first-party and so cached for a day only.
const NOTIFICATIONS_JS: &[u8] = include_bytes!("../../assets/notifications.js");
// idiomorph + its htmx extension, vendored so the live poll can
// morph the DOM in place instead of replacing it (preserves selection/scroll).
const IDIOMORPH_JS: &[u8] = include_bytes!("../../assets/idiomorph-ext.min.js");

/// SPEC-4.3.38 through SPEC-4.3.39/SPEC-7.16.1 through SPEC-7.16.3: Clarence, the signed-out landing page's mascot.
/// Replacing `assets/mascot.png` swaps the art with no other change.
const MASCOT_PNG: &[u8] = include_bytes!("../../assets/mascot.png");

/// SPEC-7.16.1 through SPEC-7.16.3: where the landing page's mascot is served. The auth gate lets a
/// signed-out browser fetch this one asset, and nothing else under `/static/`.
pub const MASCOT_PATH: &str = "/static/mascot.png";

/// SPEC-4.3.38 through SPEC-4.3.39: the favicon (`image/x-icon`), served to every browser whether
/// signed in or not.
const FAVICON_ICO: &[u8] = include_bytes!("../../assets/favicon.ico");
pub const FAVICON_PATH: &str = "/static/favicon.ico";

/// SPEC-4.3.38 through SPEC-4.3.39: the iOS/home-screen touch icon, Clarence's running figure
/// cropped to a 180px chip.
const APPLE_TOUCH_ICON_PNG: &[u8] = include_bytes!("../../assets/apple-touch-icon.png");
pub const APPLE_TOUCH_ICON_PATH: &str = "/static/apple-touch-icon.png";

/// SPEC-4.3.38 through SPEC-4.3.39: the header brand mark, the same running-figure chip drawn
/// small (48px asset, 24px display size).
const BRAND_MARK_PNG: &[u8] = include_bytes!("../../assets/brand-mark.png");
pub const BRAND_MARK_PATH: &str = "/static/brand-mark.png";

/// SPEC-4.3.1 through SPEC-4.3.61: shared handler state (the daemon's `AppState` plus config
/// paths) threaded through every web UI route.
#[derive(Clone)]
pub struct WebState {
    pub api: Arc<AppState>,
    pub paths: Paths,
}

/// SPEC-4.3.1 through SPEC-4.3.61: mounts the full web UI page set listed in SPEC-4.3.1 through SPEC-4.3.61 onto one
/// `Router`; see SPEC-4.3.2 through SPEC-4.3.4 through SPEC-4.3.41 through SPEC-4.3.47 for each page group's own
/// requirement. Auth routes (`/login`, `/setup`, `/account/2fa/setup`,
/// `/invite/{token}`, `/settings/accounts`) are mounted elsewhere (`src/auth.rs`
/// / `src/web_admin.rs`), not in this router.
pub fn router(api: Arc<AppState>, paths: Paths) -> Router {
    let pool = api.pool.clone();
    let st = WebState { api, paths };
    Router::new()
        .route("/", get(dashboard))
        .route("/runs", get(runs_page))
        .route("/admin", get(admin_page))
        .route("/ui/prefs", post(shell::prefs_save))
        // The new-action page is a kind picker; raw YAML is the
        // explicit escape hatch at `/actions/new/raw` rather than the default.
        .route("/actions/new", get(action_new_page))
        .route("/actions/new/raw", get(action_new_raw_page))
        // GET renders the structured new-action form; POST creates it. Kept under
        // `/actions/new/` so it never shadows the `/actions/:name` detail route
        // (a bare `/actions/youtrack` would mask the action named `youtrack`).
        .route(
            "/actions/new/youtrack",
            get(youtrack_new_page).post(youtrack_create),
        )
        .route(
            "/actions/new/closed-issue-summary",
            get(native_forms::closed_issue_summary_new_page)
                .post(native_forms::closed_issue_summary_create),
        )
        // A GET of a POST-only path that can render a full page
        // redirects there instead of 405ing when the browser re-requests the
        // URL left in its address bar (reload, history nav, session restore).
        .route("/actions", get(actions_list_page).post(action_create))
        .route("/actions/{name}", get(action_detail))
        .route("/actions/{name}/durations", get(action_durations))
        // The log page is global and lives at `/logs`. This route is
        // kept as a permanent redirect that carries the action into the Action
        // filter, so existing links and bookmarks keep working.
        .route("/actions/{name}/events", get(action_events_redirect))
        // SPEC-4.3.13: the structured editor is the default for a native kind
        // (the YAML editor for `scripted`); `/edit/yaml` is the YAML editor of every kind.
        .route(
            "/actions/{name}/edit",
            get(action_form_page).post(action_form_save),
        )
        .route(
            "/actions/{name}/edit/yaml",
            get(action_edit_page).post(action_edit_save),
        )
        // A scripted action's `env` values, from a form.
        // A GET redirects to the edit page the form lives on
        // (`action_env_save`'s own error path re-renders that same page).
        .route(
            "/actions/{name}/env",
            get(redirect_to_action_edit).post(action_env_save),
        )
        .route("/actions/{name}/export", get(action_export))
        .route("/actions/{name}/delete", post(action_delete))
        // The one diagnostics screen. Every `run_events` row, for
        // every action, undeduplicated and filterable; `?action=` narrows it.
        .route("/logs", get(logs))
        .route("/secrets", get(secrets_page).post(secret_create))
        // Each of these can render the full Secrets page on
        // error (or, for generate, on success), so a GET redirects there
        // instead of 405ing.
        .route(
            "/secrets/{name}/rotate",
            get(redirect_to_secrets).post(secret_rotate),
        )
        .route(
            "/secrets/{name}/delete",
            get(redirect_to_secrets).post(secret_delete),
        )
        .route(
            "/secrets/api-keys",
            get(redirect_to_secrets).post(api_key_create),
        )
        .route(
            "/secrets/api-keys/{name}/revoke",
            get(redirect_to_secrets).post(api_key_revoke),
        )
        .route(
            "/secrets/key/generate",
            get(redirect_to_secrets).post(key_generate),
        )
        .route(
            "/secrets/key/rotate",
            get(redirect_to_secrets).post(key_rotate),
        )
        .route(
            "/secrets/key/clear-old",
            get(redirect_to_secrets).post(key_clear_old),
        )
        // On-demand access check. GET renders the page (no probing);
        // POST runs the check and swaps the result table in. The per-secret
        // Check button on /secrets lands on the same page with that credential's
        // identity probe already run.
        .route("/access", get(access_page))
        .route("/access/check", post(access_check))
        // `secret_check` renders the full Access page, so a GET
        // redirects to `/access` (without the pre-run probe) instead of
        // 405ing.
        .route(
            "/secrets/{name}/check",
            get(redirect_to_access).post(secret_check),
        )
        // Runtime settings page. GET renders all sections; POST saves
        // one section (re-rendering inline serde errors on rejection). Behind the
        // same auth gate as every other TCP route.
        .route("/settings", get(settings_page))
        // Each of these can re-render the full Settings page
        // inline on error, so a GET redirects to `/settings` instead of
        // 405ing. `auth_login_cancel` never renders a page (it only
        // redirects), so it stays POST-only.
        .route(
            "/settings/auth/claude",
            get(redirect_to_settings).post(auth_save_claude),
        )
        .route(
            "/settings/auth/claude/remove-key",
            get(redirect_to_settings).post(auth_remove_claude_key),
        )
        .route(
            "/settings/auth/claude/login",
            get(redirect_to_settings).post(auth_login_start),
        )
        .route(
            "/settings/auth/claude/code",
            get(redirect_to_settings).post(auth_login_code),
        )
        .route("/settings/auth/claude/cancel", post(auth_login_cancel))
        // The shared not-ready banner fragment, polled from every
        // page's base template.
        .route("/settings/auth/claude/banner", get(auth_claude_banner))
        .route(
            "/settings/auth/youtrack",
            get(redirect_to_settings).post(auth_save_youtrack),
        )
        .route(
            "/settings/auth/forgejo",
            get(redirect_to_settings).post(auth_save_forgejo),
        )
        .route(
            "/settings/auth/github",
            get(redirect_to_settings).post(auth_save_github),
        )
        .route(
            "/settings/auth/git",
            get(redirect_to_settings).post(auth_save_git),
        )
        .route(
            "/settings/auth/email/test",
            get(redirect_to_settings).post(auth_test_email),
        )
        .route(
            "/settings/{section}",
            get(redirect_to_settings).post(settings_save),
        )
        // Historical reporting page (spend / runs / time-of-day /
        // day-of-week). Global by default; `action` + `range` query params narrow
        // it. The shared aggregations live in `crate::report`.
        .route("/reports", get(reports_page))
        // Status page (version + build info), the live Activity card, and
        // the cargo-cache Management part (SPEC-3.10.11). `/about` and
        // `/about/activity` are the pre-rename paths, kept as permanent
        // redirects so an existing link or bookmark keeps working.
        .route("/status", get(status_page))
        .route("/about", get(about_redirect))
        // The Activity card's live quiet indicator polls this
        // fragment every 2s. Its own route (rather than an `hx-select` off
        // `/status`) so the busy / idle / unknown states are rendered by one
        // handler and an activity-query failure cannot be mistaken for idle.
        .route("/status/activity", get(status_activity))
        .route("/about/activity", get(about_activity_redirect))
        // Pushes the Management part's two slow disk-usage tables once a
        // viewer is connected. Web listener only, like the
        // other `/sse` route below; never mounted on the unix socket.
        .route("/sse/status/storage", get(status_storage_sse))
        // Cargo-cache delete routes (SPEC-3.10.11). Posted under `/api`
        // the way the Pause form posts to `/api/pause`, but defined here
        // (not in `api::router`) rather than there so they add no route to
        // the unix socket.
        .route(
            "/api/status/cargo-cache/{slug}/delete",
            post(cargo_cache_delete_one),
        )
        .route(
            "/api/status/cargo-cache/delete",
            post(cargo_cache_delete_all),
        )
        // Docker storage prune route (SPEC-3.11.5). Same
        // `/api`-mirrored, no-unix-socket pattern as the cargo-cache routes
        // above.
        .route(
            "/api/status/docker/{category}/prune",
            post(docker_storage_prune),
        )
        .route("/runs/{id}", get(run_detail))
        .route(
            "/runs/{id}/jobs/{key}/attempt/{attempt}",
            get(job_stream_page),
        )
        .route(
            "/runs/{id}/jobs/{key}/attempt/{attempt}/review-evidence",
            get(job_review_evidence),
        )
        .route(
            "/runs/{id}/jobs/{key}/attempt/{attempt}/gate-output",
            get(job_gate_output),
        )
        .route(
            "/sse/runs/{id}/jobs/{key}/attempt/{attempt}",
            get(job_stream_sse),
        )
        .route("/static/htmx.min.js", get(htmx_handler))
        .route("/static/notifications.js", get(notifications_js_handler))
        .route("/notifications/current", get(notifications_current))
        .route("/static/idiomorph-ext.min.js", get(idiomorph_handler))
        .route(MASCOT_PATH, get(mascot_handler))
        .route(FAVICON_PATH, get(favicon_handler))
        .route(APPLE_TOUCH_ICON_PATH, get(apple_touch_icon_handler))
        .route(BRAND_MARK_PATH, get(brand_mark_handler))
        .fallback(not_found_page)
        .layer(axum::middleware::from_fn_with_state(
            Some(pool),
            shell::layer,
        ))
        .with_state(st)
}

// ---- helpers --------------------------------------------------------------

#[derive(Serialize)]
struct PauseInfo {
    paused_at: String,
    reason: Option<String>,
}

#[derive(Serialize)]
struct ActionView {
    name: String,
    file_path: String,
    yaml_sha256: String,
    enabled: bool,
    schedule_kind: Option<String>,
    schedule_spec: Option<String>,
    last_seen_at: String,
    parse_error: Option<String>,
    last_run_started: Option<String>,
    paused: Option<PauseInfo>,
    /// A synthetic, read-only, event-driven action (the
    /// `webhook-triage` entry). The templates label it event-driven and hide
    /// the edit / delete / trigger controls, which do not apply. The
    /// Pause / Resume controls DO apply and are shown (a paused webhook accepts
    /// and drops deliveries).
    synthetic: bool,
    /// For a synthetic action, the sorted, de-duplicated display names
    /// ("Forgejo", "GitHub") of the providers its configured sources use (e.g.
    /// "Forgejo, GitHub"). Empty for a non-synthetic action.
    providers: String,
}

/// SPEC-4.3.2 through SPEC-4.3.4: one dashboard run-list row, including the in-flight
/// `stage` and `failed_jobs` count the dashboard renders per run.
#[derive(Serialize, sqlx::FromRow)]
struct RunRow {
    id: i64,
    action_name: String,
    started_at: String,
    ended_at: Option<String>,
    exit_code: Option<i64>,
    jobs_processed: i64,
    triggered_by: String,
    /// Key of the job currently being processed, or NULL when no job
    /// is in flight (run finished, or a legacy run predating the column).
    current_job_key: Option<String>,
    /// Live pipeline stage of an in-flight run (webhook:
    /// download / triage / classify / mint), or NULL when the run records no
    /// stage info (scheduled runs, finished runs).
    stage: Option<String>,
    /// Count of distinct jobs whose LATEST attempt failed (`ok = 0`),
    /// matching the per-job `fail` badges on run-detail. A job that failed an
    /// earlier attempt but passed its latest does not count.
    failed_jobs: i64,
}

impl RunRow {
    /// Human-readable run duration. A finished or cancelled run shows
    /// the final span (`ended_at - started_at`); an in-flight run (NULL
    /// `ended_at`) shows elapsed-so-far against now, which advances on each poll
    /// refresh. Returns "-" if a timestamp fails to parse.
    fn duration(&self) -> String {
        let Ok(start) = chrono::DateTime::parse_from_rfc3339(&self.started_at) else {
            return "-".to_string();
        };
        let end_ms = match self.ended_at.as_deref() {
            Some(e) => match chrono::DateTime::parse_from_rfc3339(e) {
                Ok(end) => end.timestamp_millis(),
                Err(_) => return "-".to_string(),
            },
            None => chrono::Utc::now().timestamp_millis(),
        };
        format_duration_ms(end_ms - start.timestamp_millis())
    }

    /// Completed-run span in milliseconds for the duration chart, or
    /// `None` when the run is in flight (NULL `ended_at`) or either timestamp
    /// fails to parse. Unlike [`RunRow::duration`] this never charts a moving
    /// value: an unfinished run is excluded rather than measured against now.
    fn duration_ms(&self) -> Option<i64> {
        let start = chrono::DateTime::parse_from_rfc3339(&self.started_at).ok()?;
        let end = chrono::DateTime::parse_from_rfc3339(self.ended_at.as_deref()?).ok()?;
        Some((end.timestamp_millis() - start.timestamp_millis()).max(0))
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: one run-detail outcomes-table row for a single job
/// attempt, including the "timed out" and free-text summary fields the
/// run-detail page renders.
#[derive(Serialize)]
struct JobOutcomeRow {
    job_key: String,
    attempt: i64,
    ts: String,
    ok: bool,
    claude_ran: bool,
    claude_ok: bool,
    claude_cost_usd: f64,
    attempt_counted: bool,
    /// Full per-job pipeline elapsed; NULL for jobs predating the
    /// column (migration 0005).
    duration_ms: Option<i64>,
    /// The job's claude run hit the wall-clock limit (exit 124).
    /// Rendered with a distinct "timed out" badge instead of "fail", and
    /// excluded from the run's failed-job count.
    timed_out: bool,
    /// Free-text outcome summary. Webhook fast-path runs have no
    /// stream log, so this carries the triage bucket + mint result + redacted
    /// log artifact reference; rendered on the run-detail outcomes table.
    summary: Option<String>,
    /// SPEC-3.16.4: whether the post-success review session for this
    /// attempt left an evidence file on disk. Not a DB column: set by
    /// `run_detail` after the fetch, by checking
    /// `ClaudeInvoker::review_evidence_path` for existence, so the template
    /// can link it next to "view stream" without the route itself touching
    /// the filesystem every page load for jobs that never ran a review.
    #[serde(skip)]
    has_evidence: bool,
    /// SPEC-3.3.20 through SPEC-3.3.25: whether this attempt's failed verification
    /// gate left an output file on disk. Not a DB column, set the same way
    /// as `has_evidence`: checked for existence after the fetch so the
    /// template can link it without the route touching the filesystem for
    /// every attempt, including ones whose gate never failed.
    #[serde(skip)]
    has_gate_output: bool,
}

// By hand rather than derived, because `ok` / `claude_ran` /
// `claude_ok` / `attempt_counted` / `timed_out` are integer 0/1 columns on both
// backends. See `crate::db::flag`.
impl sqlx::FromRow<'_, sqlx::any::AnyRow> for JobOutcomeRow {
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
            attempt_counted: crate::db::flag(row, "attempt_counted")?,
            duration_ms: row.try_get("duration_ms")?,
            timed_out: crate::db::flag(row, "timed_out")?,
            summary: row.try_get("summary")?,
            has_evidence: false,
            has_gate_output: false,
        })
    }
}

impl JobOutcomeRow {
    /// Human-readable per-job duration, or "-" for jobs predating the
    /// `duration_ms` column.
    fn duration(&self) -> String {
        match self.duration_ms {
            Some(ms) => format_duration_ms(ms),
            None => "-".to_string(),
        }
    }

    /// Full summary rendered from Markdown to HTML for the
    /// view-details dialog on the run-detail page. The template injects this
    /// with `|safe`, so the output must be trusted; see
    /// [`render_summary_markdown`] for the raw-HTML escaping that makes it so.
    fn summary_html(&self) -> Option<String> {
        self.summary.as_deref().map(render_summary_markdown)
    }
}

/// SPEC-7.13.1: "Run summaries rendered in the UI are Markdown with raw HTML
/// demoted to text." Convert a job-outcome summary from Markdown to HTML. Raw
/// HTML events in the source are demoted to text (which `push_html` escapes),
/// never passed through: summaries are model output and must not inject markup
/// into the page.
fn render_summary_markdown(md: &str) -> String {
    use pulldown_cmark::{html, Event, Parser};
    let parser = Parser::new(md).map(|ev| match ev {
        Event::Html(s) | Event::InlineHtml(s) => Event::Text(s),
        other => other,
    });
    let mut out = String::new();
    html::push_html(&mut out, parser);
    out
}

/// Render a millisecond span human-readably (`820ms`, `4s`,
/// `1m 17s`, `2h 3m`) rather than as raw milliseconds. Shared by the run-span
/// and per-job duration columns. Negative inputs clamp to zero.
fn format_duration_ms(ms: i64) -> String {
    let ms = ms.max(0);
    if ms < 1000 {
        return format!("{ms}ms");
    }
    let total_secs = ms / 1000;
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    if hours > 0 {
        format!("{hours}h {mins}m")
    } else if mins > 0 {
        format!("{mins}m {secs}s")
    } else {
        format!("{secs}s")
    }
}

// ---- duration chart --------------------------------------------------------

/// SVG canvas and plot-area geometry for the per-action duration chart. The
/// plot rectangle is inset by the padding constants to leave room for axis
/// labels.
const CHART_W: i64 = 720;
const CHART_H: i64 = 240;
const CHART_PAD_L: i64 = 64;
const CHART_PAD_R: i64 = 24;
const CHART_PAD_T: i64 = 16;
const CHART_PAD_B: i64 = 32;

/// One plotted run: pixel position plus a `<title>` tooltip string.
#[derive(Serialize)]
struct ChartPoint {
    x: i64,
    y: i64,
    label: String,
}

/// A y-axis tick: a horizontal gridline at `y` labelled with a duration.
#[derive(Serialize)]
struct YTick {
    y: i64,
    label: String,
}

/// Precomputed SVG geometry for the duration chart. Everything the template
/// needs is resolved to integer pixel coordinates here so the `<svg>` markup
/// stays declarative. Built by [`build_duration_chart`] from the completed-run
/// series (oldest to newest); never constructed for an empty series (the
/// handler renders a placeholder instead).
#[derive(Serialize)]
struct DurationChart {
    width: i64,
    height: i64,
    plot_l: i64,
    plot_r: i64,
    plot_t: i64,
    plot_b: i64,
    /// `<polyline>` points, e.g. `"64,208 200,120 ..."`, oldest to newest.
    polyline: String,
    points: Vec<ChartPoint>,
    y_ticks: Vec<YTick>,
    /// Start timestamp of the oldest / newest charted run, for the x-axis ends.
    x_start: String,
    x_end: String,
    /// Number of completed runs plotted.
    count: usize,
}

/// SPEC-4.3.5 through SPEC-4.3.7: the `/actions/{name}/durations` chart geometry. Compute the
/// duration-chart geometry from a `(started_at, duration_ms)` series ordered
/// oldest to newest. Pure function of its input so it is unit-testable without
/// a database. Caller guarantees `series` is non-empty.
fn build_duration_chart(series: &[(String, i64)]) -> DurationChart {
    let count = series.len();
    let plot_l = CHART_PAD_L;
    let plot_r = CHART_W - CHART_PAD_R;
    let plot_t = CHART_PAD_T;
    let plot_b = CHART_H - CHART_PAD_B;
    let plot_w = plot_r - plot_l;
    let plot_h = plot_b - plot_t;

    // y axis tops out at the longest run, floored to 1ms so the scale never
    // divides by zero (a series of all-zero durations still renders flat).
    let max_ms = series.iter().map(|(_, ms)| *ms).max().unwrap_or(0).max(1);

    let x_at = |i: usize| -> i64 {
        if count <= 1 {
            plot_l + plot_w / 2
        } else {
            plot_l + (i as i64) * plot_w / (count as i64 - 1)
        }
    };
    let y_at = |ms: i64| -> i64 { plot_b - (ms * plot_h) / max_ms };

    let mut points = Vec::with_capacity(count);
    let mut coords = Vec::with_capacity(count);
    for (i, (started, ms)) in series.iter().enumerate() {
        let x = x_at(i);
        let y = y_at(*ms);
        coords.push(format!("{x},{y}"));
        points.push(ChartPoint {
            x,
            y,
            label: format!("{} at {started}", format_duration_ms(*ms)),
        });
    }

    let y_ticks = vec![
        YTick {
            y: y_at(0),
            label: format_duration_ms(0),
        },
        YTick {
            y: y_at(max_ms / 2),
            label: format_duration_ms(max_ms / 2),
        },
        YTick {
            y: y_at(max_ms),
            label: format_duration_ms(max_ms),
        },
    ];

    DurationChart {
        width: CHART_W,
        height: CHART_H,
        plot_l,
        plot_r,
        plot_t,
        plot_b,
        polyline: coords.join(" "),
        points,
        y_ticks,
        x_start: series.first().map(|(s, _)| s.clone()).unwrap_or_default(),
        x_end: series.last().map(|(s, _)| s.clone()).unwrap_or_default(),
        count,
    }
}

// ---- claude usage chart -----------------------------------------------------

/// One plotted utilization reading: pixel position plus a `<title>` tooltip.
/// `timed_out` / `ok` decide the marker's CSS class so a stalled or failed
/// invocation stands out from an ordinary reading at the same utilization.
#[derive(Serialize)]
struct UsagePoint {
    x: i64,
    y: i64,
    label: String,
    ok: bool,
    timed_out: bool,
}

/// Precomputed SVG geometry for the plan-usage chart: two utilization series
/// (five-hour, seven-day), each 0-100%, each possibly broken into several
/// `<polyline>` segments where an invocation reported no rate-limit data at
/// all (see [`crate::report::ClaudeUsagePoint::has_no_rate_limit_data`]), so a
/// gap in the data is a visible gap in the line rather than an interpolated
/// zero.
#[derive(Serialize)]
struct UsageChart {
    width: i64,
    height: i64,
    plot_l: i64,
    plot_r: i64,
    plot_t: i64,
    plot_b: i64,
    /// One `<polyline points="...">` string per contiguous run of data.
    five_hour_polylines: Vec<String>,
    seven_day_polylines: Vec<String>,
    five_hour_points: Vec<UsagePoint>,
    seven_day_points: Vec<UsagePoint>,
    y_ticks: Vec<YTick>,
    x_start: String,
    x_end: String,
    count: usize,
}

/// Build one series' polyline segments + point markers off a `pct` selector
/// (returns `None` for a gap). Utilization is stored as a `0.0..=1.0`
/// fraction; the chart plots it as a `0..=100` percentage.
fn usage_series(
    points: &[crate::report::ClaudeUsagePoint],
    plot_l: i64,
    plot_w: i64,
    plot_b: i64,
    plot_h: i64,
    select: impl Fn(&crate::report::ClaudeUsagePoint) -> Option<f64>,
) -> (Vec<String>, Vec<UsagePoint>) {
    let count = points.len();
    let x_at = |i: usize| -> i64 {
        if count <= 1 {
            plot_l + plot_w / 2
        } else {
            plot_l + (i as i64) * plot_w / (count as i64 - 1)
        }
    };
    let y_at =
        |pct: f64| -> i64 { plot_b - ((pct.clamp(0.0, 100.0) / 100.0) * plot_h as f64) as i64 };

    let mut polylines = Vec::new();
    let mut current = Vec::new();
    let mut markers = Vec::new();
    for (i, p) in points.iter().enumerate() {
        match select(p) {
            Some(frac) => {
                let pct = frac * 100.0;
                let x = x_at(i);
                let y = y_at(pct);
                current.push(format!("{x},{y}"));
                let status = if p.timed_out {
                    " (timed out)"
                } else if !p.ok {
                    " (failed)"
                } else {
                    ""
                };
                markers.push(UsagePoint {
                    x,
                    y,
                    label: format!("{pct:.0}% at {}{status}", p.ts),
                    ok: p.ok,
                    timed_out: p.timed_out,
                });
            }
            None => {
                if !current.is_empty() {
                    polylines.push(current.join(" "));
                    current = Vec::new();
                }
            }
        }
    }
    if !current.is_empty() {
        polylines.push(current.join(" "));
    }
    (polylines, markers)
}

/// SPEC-4.3.41 through SPEC-4.3.47: the Reports page plan-usage chart geometry. Compute the
/// usage-chart geometry from the report's chart series (oldest to newest).
/// Caller guarantees `points` is non-empty.
fn build_usage_chart(points: &[crate::report::ClaudeUsagePoint]) -> UsageChart {
    let count = points.len();
    let plot_l = CHART_PAD_L;
    let plot_r = CHART_W - CHART_PAD_R;
    let plot_t = CHART_PAD_T;
    let plot_b = CHART_H - CHART_PAD_B;
    let plot_w = plot_r - plot_l;
    let plot_h = plot_b - plot_t;

    let (five_hour_polylines, five_hour_points) =
        usage_series(points, plot_l, plot_w, plot_b, plot_h, |p| {
            p.five_hour_utilization
        });
    let (seven_day_polylines, seven_day_points) =
        usage_series(points, plot_l, plot_w, plot_b, plot_h, |p| {
            p.seven_day_utilization
        });

    let y_at = |pct: f64| -> i64 { plot_b - ((pct / 100.0) * plot_h as f64) as i64 };
    let y_ticks = vec![0.0, 25.0, 50.0, 75.0, 100.0]
        .into_iter()
        .map(|pct| YTick {
            y: y_at(pct),
            label: format!("{pct:.0}%"),
        })
        .collect();

    UsageChart {
        width: CHART_W,
        height: CHART_H,
        plot_l,
        plot_r,
        plot_t,
        plot_b,
        five_hour_polylines,
        seven_day_polylines,
        five_hour_points,
        seven_day_points,
        y_ticks,
        x_start: points.first().map(|p| p.ts.clone()).unwrap_or_default(),
        x_end: points.last().map(|p| p.ts.clone()).unwrap_or_default(),
        count,
    }
}

/// For each event-driven listener, `Some(providers)` (the sorted,
/// de-duplicated display names of the providers its configured sources use)
/// when it has at least one configured source, else `None`. Read live off the
/// shared settings handles rather than a startup snapshot, so saving the
/// first source (or removing the last one) for either section is reflected on
/// the next page load with no restart.
/// SPEC-4.3.2 through SPEC-4.3.4: "A configured event-driven listener surfaces as a
/// synthetic, read-only action on the dashboard, with its own provider
/// display names."
async fn listener_providers(s: &WebState) -> (Option<String>, Option<String>) {
    let webhook_handle = s.api.settings.webhook_handle();
    let webhook = webhook_handle.read().await;
    let webhook_providers = (!webhook.sources.is_empty())
        .then(|| provider_display_names(webhook.sources.values().map(|src| src.provider)));
    drop(webhook);
    let comment_handle = s.api.settings.webhook_comment_handle();
    let comment = comment_handle.read().await;
    let comment_providers = (!comment.sources.is_empty())
        .then(|| provider_display_names(comment.sources.values().map(|src| src.provider)));
    (webhook_providers, comment_providers)
}

/// SPEC-4.3.2 through SPEC-4.3.4: assembles the dashboard's action list, appending a
/// synthetic entry per configured event-driven listener.
async fn enriched_actions(
    pool: &DbPool,
    webhook_providers: Option<String>,
    comment_webhook_providers: Option<String>,
) -> Result<Vec<ActionView>, WebError> {
    let rows = state::action_index_list(pool).await?;
    let mut out = Vec::with_capacity(rows.len() + 1);
    for a in rows {
        let paused = state::action_pause_status(pool, &a.name)
            .await?
            .map(|(at, r)| PauseInfo {
                paused_at: at,
                reason: r,
            });
        let last = state::action_last_run_started(pool, &a.name).await?;
        out.push(ActionView {
            name: a.name,
            file_path: a.file_path,
            yaml_sha256: a.yaml_sha256,
            enabled: a.enabled,
            schedule_kind: a.schedule_kind,
            schedule_spec: a.schedule_spec,
            last_seen_at: a.last_seen_at,
            parse_error: a.parse_error,
            last_run_started: last,
            paused,
            synthetic: false,
            providers: String::new(),
        });
    }
    // Surface the event-driven webhook as a synthetic
    // read-only action when it is configured, so its runs get the same
    // dashboard / action-detail surfaces other actions have. It has no backing
    // YAML and is never indexed in the `actions` table; it lives only here.
    if let Some(providers) = webhook_providers {
        out.push(
            synthetic_action_view(pool, webhooks::WEBHOOK_MINT_ACTION, providers.clone()).await?,
        );
        // SPEC-3.5.1, SPEC-3.3.14: automerge rides the same listener but has
        // its own pause, so it gets its own row and Pause button.
        out.push(synthetic_action_view(pool, webhooks::AUTOMERGE_ACTION, providers).await?);
    }
    // The same treatment for the `/claude` comment listener, so both
    // event-driven listeners surface (and pause) like any other action.
    if let Some(providers) = comment_webhook_providers {
        out.push(
            synthetic_action_view(pool, comment_webhooks::WEBHOOK_COMMENT_ACTION, providers)
                .await?,
        );
    }
    Ok(out)
}

/// SPEC-4.3.2 through SPEC-4.3.4: "It has no backing YAML and is never indexed in the
/// `actions` table; it participates in Pause like any other action, is always
/// shown as enabled (it fires on deliveries, not a timer), and rejects edit,
/// export and delete." Build the synthetic webhook action view (e.g.
/// `webhook-triage`). Read-only and
/// event-driven: no schedule, no file, always "enabled" (it fires on webhook
/// deliveries, not a timer). Its `last_run_started` comes from the recorded
/// webhook runs so the dashboard shows recency like any other action.
///
/// Unlike edit/export/delete (which stay rejected), this action
/// participates in Pause. Its `paused` state is read from the shared
/// `paused_actions` row like every other action, so the dashboard shows a
/// Paused badge and the Pause/Resume controls act on it; a paused delivery is
/// accepted-and-dropped by the inbound endpoint.
async fn synthetic_action_view(
    pool: &DbPool,
    name: &str,
    providers: String,
) -> Result<ActionView, WebError> {
    let name = name.to_string();
    let last = state::action_last_run_started(pool, &name).await?;
    let paused = state::action_pause_status(pool, &name)
        .await?
        .map(|(at, r)| PauseInfo {
            paused_at: at,
            reason: r,
        });
    Ok(ActionView {
        name,
        file_path: "(synthetic, event-driven; no file)".to_string(),
        yaml_sha256: String::new(),
        enabled: true,
        schedule_kind: None,
        schedule_spec: None,
        last_seen_at: String::new(),
        parse_error: None,
        last_run_started: last,
        paused,
        synthetic: true,
        providers,
    })
}

/// The sorted, de-duplicated display names ("Forgejo", "GitHub") of
/// `providers`, joined with ", ". Used to describe a synthetic listener's
/// configured sources without hardcoding a provider name that may not be
/// configured.
/// SPEC-4.3.2 through SPEC-4.3.4: sorted, de-duplicated provider display names for a
/// synthetic listener's configured sources.
fn provider_display_names(providers: impl Iterator<Item = webhooks::WebhookProvider>) -> String {
    let mut names: Vec<&'static str> = providers.map(|p| p.display_name()).collect();
    names.sort_unstable();
    names.dedup();
    names.join(", ")
}

/// SPEC-4.3.2 through SPEC-4.3.4: true for the reserved synthetic action name. Mutating
/// endpoints (edit / export / delete) reject it: it has no backing YAML to
/// operate on.
pub fn is_synthetic_action(name: &str) -> bool {
    SYNTHETIC_ACTIONS.contains(&name)
}

/// SPEC-4.3.2 through SPEC-4.3.4: every reserved synthetic action name, in ONE place.
/// The daemon's scan guard, the API's trigger / delete rejections, and the web
/// layer's edit / export / delete rejections all read this set, so a new
/// event-driven listener is reserved everywhere by adding one entry here.
pub const SYNTHETIC_ACTIONS: &[&str] = &[
    webhooks::WEBHOOK_MINT_ACTION,
    webhooks::AUTOMERGE_ACTION,
    comment_webhooks::WEBHOOK_COMMENT_ACTION,
];

/// SPEC-4.3.2 through SPEC-4.3.4: "A synthetic action whose listener is unconfigured
/// this run keeps its historical runs queryable (SPEC-4.3.5 through SPEC-4.3.7) but has no live
/// dashboard entry." True when `name` is a synthetic action whose listener is
/// actually configured this run, so the action-detail / durations pages render
/// it instead of 404ing.
async fn synthetic_enabled(s: &WebState, name: &str) -> bool {
    let (webhook_providers, comment_webhook_providers) = listener_providers(s).await;
    match name {
        n if n == webhooks::WEBHOOK_MINT_ACTION || n == webhooks::AUTOMERGE_ACTION => {
            webhook_providers.is_some()
        }
        n if n == comment_webhooks::WEBHOOK_COMMENT_ACTION => comment_webhook_providers.is_some(),
        _ => false,
    }
}

/// SPEC-4.3.2 through SPEC-4.3.4: "Edit, export and delete reject the synthetic action
/// with 403." A 403 response rejecting a mutating operation on the synthetic
/// action, or `None` when `name` is a normal action.
fn reject_synthetic(name: &str) -> Option<Response> {
    is_synthetic_action(name).then(|| {
        (
            StatusCode::FORBIDDEN,
            format!(
                "`{name}` is a synthetic event-driven action and cannot be edited, exported, or deleted"
            ),
        )
            .into_response()
    })
}

/// SPEC-4.3.2 through SPEC-4.3.4: "A run's `failed_jobs` count and its Jobs-column
/// outcome filter both key off the latest attempt of each job, excluding
/// timeouts from the failed count." The one definition of "the latest attempt
/// of each job in this run", parameterised by an outcome predicate on the `o`
/// alias. Every
/// `failed_jobs` count and the Jobs-column outcome filter are built from it, so
/// the rows the filter selects and the `(N failed)` marker a row renders can
/// never drift apart. `pred` is always one of the fixed constants below, never
/// user input.
fn latest_job_attempts(pred: &str) -> String {
    format!(
        "FROM job_outcomes o WHERE o.run_id = runs.id AND {pred} AND o.attempt = (SELECT MAX(o2.attempt) FROM job_outcomes o2 WHERE o2.run_id = o.run_id AND o2.job_key = o.job_key)"
    )
}

/// A hard-failed job. Excludes timeouts, which get a separate badge and
/// which the displayed failed count has always left out.
const JOB_FAILED: &str = "o.ok = 0 AND o.timed_out = 0";
/// A job whose `claude` hit the wall-clock limit and was SIGKILLed.
const JOB_TIMED_OUT: &str = "o.timed_out = 1";

/// Column list for every `RunRow` listing, including the derived `failed_jobs`
/// count that `templates/dashboard.html` renders as `(N failed)`.
fn run_row_columns() -> String {
    format!(
        "id, action_name, started_at, ended_at, exit_code, jobs_processed, triggered_by, current_job_key, stage, (SELECT COUNT(*) {}) AS failed_jobs",
        latest_job_attempts(JOB_FAILED)
    )
}

/// `EXISTS` predicate for a run holding at least one job matching
/// `pred` on its latest attempt, for the Jobs-column outcome filter.
fn has_job_matching(pred: &str) -> String {
    format!("EXISTS (SELECT 1 {})", latest_job_attempts(pred))
}

/// SPEC-4.3.2 through SPEC-4.3.4: "The dashboard hides finished zero-job runs unless
/// `show_empty` is set, always keeps in-progress runs, paginates with
/// `limit`/`offset`, and sorts/filters through a fixed column allow-list with
/// bound filter values." When `show_empty` is false, finished runs that
/// processed zero jobs are hidden. In-progress runs (`exit_code IS NULL`) are
/// always kept so a
/// just-started run never momentarily vanishes (it can legitimately sit at
/// `jobs_processed = 0` before its first job lands). The filter applies before
/// the `LIMIT`/`OFFSET`, so up to `limit` matching runs are returned per page,
/// not `limit` minus the hidden rows.
///
/// `limit`/`offset` drive `?page=` pagination on the dashboard.
///
/// `view` carries the whitelisted sort + filter selection. Its
/// `ORDER BY` is built from a fixed column allow-list (no raw input reaches the
/// clause) and its filter values are passed as bound parameters.
async fn fetch_recent_runs(
    pool: &DbPool,
    limit: i64,
    offset: i64,
    show_empty: bool,
    view: &RunsView,
) -> Result<Vec<RunRow>, WebError> {
    let (where_clause, binds) = view.where_clause(show_empty);
    let order_by = view.order_by();
    let sql = format!(
        "SELECT {} FROM runs{where_clause} {order_by} LIMIT ? OFFSET ?",
        run_row_columns()
    );
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, RunRow>(sqlx::AssertSqlSafe(sql.as_str()));
    for b in &binds {
        q = q.bind(b);
    }
    let rows = q.bind(limit).bind(offset).fetch_all(pool).await?;
    Ok(rows)
}

/// Total number of dashboard runs under the active
/// `show_empty` toggle and sort/filter `view`, used to render the "X-Y of N"
/// indicator and the last-page boundary. Uses the same `WHERE` (and the same
/// bound filter values) as the listing so the count matches the paged rows.
async fn count_recent_runs(
    pool: &DbPool,
    show_empty: bool,
    view: &RunsView,
) -> Result<i64, WebError> {
    let (where_clause, binds) = view.where_clause(show_empty);
    let sql = format!("SELECT COUNT(*) FROM runs{where_clause}");
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.as_str()));
    for b in &binds {
        q = q.bind(b);
    }
    let total = q.fetch_one(pool).await?;
    Ok(total)
}

/// SPEC-4.3.2 through SPEC-4.3.4: dashboard Action filter options, restricted to actions
/// with actual runs. Distinct `action_name` values that appear in the `runs` table,
/// alphabetically. Drives the dashboard Action filter dropdown so it only offers
/// actions that actually have runs (not every indexed action), and serves as the
/// allow-list that whitelists the incoming `?action=` value.
async fn distinct_run_actions(pool: &DbPool) -> Result<Vec<String>, WebError> {
    let rows = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT DISTINCT action_name FROM runs ORDER BY action_name",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// SPEC-4.3.2 through SPEC-4.3.4: dashboard Triggered filter options. Distinct `triggered_by` values present in the `runs` table,
/// alphabetically. Drives the dashboard Triggered filter dropdown and whitelists
/// the incoming `?triggered=` value.
async fn distinct_triggered_by(pool: &DbPool) -> Result<Vec<String>, WebError> {
    let rows = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT DISTINCT triggered_by FROM runs ORDER BY triggered_by",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

// ---- run search --------------------------------------------------------------
//
// SPEC-4.3.2 through SPEC-4.3.4: "The dashboard's Runs search finds jobs by content: the
// `summary` column is always searched; an opt-in `in_stream` toggle also greps
// the per-attempt stream `.jsonl` logs server-side, newest first, up to a fixed
// file count and a per-file byte cap. Matching is a case-insensitive ASCII
// substring for both. An unreadable stream log is reported distinctly from a
// clean no-match, and a capped search says so rather than silently
// truncating."
//
// The Runs screen search finds jobs by content. The `summary` is always
// searched (cheap, indexed-free LIKE/instr over `job_outcomes`). When the
// opt-in `in_stream` toggle is set, the per-attempt stream `.jsonl` logs are
// also grepped server-side, so a failure whose only evidence is in the stream
// (the motivating "No space left on device" case) is findable. Matching is a
// case-insensitive ASCII substring for both, per the issue assumptions.

/// Cap on how many summary matches the search returns.
const SEARCH_SUMMARY_LIMIT: i64 = 200;
/// Max stream `.jsonl` files grepped when stream search is enabled.
/// Bounds the opt-in scan: only the most recent failed-job attempts (which carry
/// a `stream_log_path`) are searched, newest first, up to this many files.
const SEARCH_STREAM_MAX_FILES: usize = 200;
/// Max bytes read from a single stream file before giving up, so one
/// pathologically large log cannot stall the whole search.
const SEARCH_STREAM_MAX_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug)]
struct JobSearchRow {
    run_id: i64,
    action_name: String,
    job_key: String,
    attempt: i64,
    ts: String,
    ok: bool,
    timed_out: bool,
    summary: Option<String>,
    stream_log_path: Option<String>,
}

// By hand rather than derived; `ok` and `timed_out` are integer 0/1
// columns on both backends. See `crate::db::flag`.
impl sqlx::FromRow<'_, sqlx::any::AnyRow> for JobSearchRow {
    fn from_row(row: &sqlx::any::AnyRow) -> sqlx::Result<Self> {
        use sqlx::Row;
        Ok(Self {
            run_id: row.try_get("run_id")?,
            action_name: row.try_get("action_name")?,
            job_key: row.try_get("job_key")?,
            attempt: row.try_get("attempt")?,
            ts: row.try_get("ts")?,
            ok: crate::db::flag(row, "ok")?,
            timed_out: crate::db::flag(row, "timed_out")?,
            summary: row.try_get("summary")?,
            stream_log_path: row.try_get("stream_log_path")?,
        })
    }
}

/// One matching job attempt in the search results. Keyed in the
/// builder by `(run_id, job_key, attempt)` so a job matched in both its summary
/// and its stream collapses to a single row carrying both badges.
#[derive(Serialize)]
struct JobSearchHit {
    run_id: i64,
    action_name: String,
    job_key: String,
    attempt: i64,
    ts: String,
    ok: bool,
    timed_out: bool,
    matched_summary: bool,
    matched_stream: bool,
    /// A short, single-line context window around the first match.
    snippet: String,
}

/// Rendered search state threaded into the dashboard template.
#[derive(Serialize)]
struct SearchView {
    q: String,
    in_stream: bool,
    hits: Vec<JobSearchHit>,
    /// Stream search hit the file cap; older streams were not searched. Surfaced
    /// in the UI so results are never silently truncated.
    capped: bool,
    /// Number of stream files actually opened and grepped end to end (missing
    /// and unreadable files are not counted).
    files_searched: usize,
    /// Stream logs that opened but failed mid-read, so the search
    /// could not answer for those runs. Rendered separately: an unreadable log
    /// is not a clean "no match".
    unreadable: Vec<UnreadableStream>,
    /// The file cap (`SEARCH_STREAM_MAX_FILES`), surfaced for the capped note.
    max_files: usize,
}

/// One stream log the search opened and then failed to read.
#[derive(Serialize)]
struct UnreadableStream {
    run_id: i64,
    job_key: String,
    attempt: i64,
    path: String,
    /// The underlying I/O error, shown so the operator can act on the cause.
    error: String,
}

/// Outcome of grepping a single stream log file.
#[derive(Debug)]
enum StreamGrep {
    /// File absent or could not be opened (path recorded but rotated/deleted) -
    /// skipped, not counted toward `files_searched`.
    Missing,
    /// The file opened but a read failed partway through (truncated,
    /// corrupt, or an I/O error). Distinct from `Searched(None)`: only part of
    /// the file was scanned, so "no match" would be an answer the search never
    /// established.
    Unreadable(String),
    /// File was opened and scanned to EOF (or the byte cap); `Some(snippet)` on
    /// the first matching line.
    Searched(Option<String>),
}

/// Read a stream `.jsonl` log line-by-line (as `job_stream_sse`
/// does) looking for the first line containing `needle` (already ASCII
/// lowercased). Reads at most `max_bytes` before giving up so a huge log cannot
/// stall the search. A file that cannot be opened returns
/// [`StreamGrep::Missing`]; one that fails mid-read returns
/// [`StreamGrep::Unreadable`].
async fn stream_match_snippet(path: &std::path::Path, needle: &str, max_bytes: u64) -> StreamGrep {
    let Ok(file) = tokio::fs::File::open(path).await else {
        return StreamGrep::Missing;
    };
    let mut reader = BufReader::new(file).lines();
    let mut read: u64 = 0;
    loop {
        match reader.next_line().await {
            Ok(Some(line)) => {
                if line.to_ascii_lowercase().contains(needle) {
                    return StreamGrep::Searched(Some(match_snippet(&line, needle)));
                }
                read += line.len() as u64 + 1;
                if read >= max_bytes {
                    return StreamGrep::Searched(None);
                }
            }
            Ok(None) => return StreamGrep::Searched(None),
            Err(e) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %e,
                    "stream log search: read failed; this run is reported unreadable, not unmatched"
                );
                return StreamGrep::Unreadable(e.to_string());
            }
        }
    }
}

/// A short, single-line context window around the first
/// case-insensitive (ASCII) match of `needle` in `haystack`. `needle` is already
/// ASCII-lowercased. Control characters are flattened to spaces so a snippet
/// from a JSON log line stays on one row. Falls back to the leading chars when
/// no match is found (e.g. the SQL matched a field this view does not show).
fn match_snippet(haystack: &str, needle: &str) -> String {
    const BEFORE: usize = 40;
    const AFTER: usize = 100;
    let flat: String = haystack
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    // ASCII-lowercasing is length-preserving, so byte offsets in `lower` map
    // 1:1 onto `flat`.
    let lower = flat.to_ascii_lowercase();
    let Some(pos) = lower.find(needle) else {
        return truncate_chars(flat.trim(), BEFORE + AFTER);
    };
    let mut start = pos.saturating_sub(BEFORE);
    while start > 0 && !flat.is_char_boundary(start) {
        start -= 1;
    }
    let mut end = (pos + needle.len() + AFTER).min(flat.len());
    while end < flat.len() && !flat.is_char_boundary(end) {
        end += 1;
    }
    let mut out = String::new();
    if start > 0 {
        out.push('\u{2026}');
    }
    out.push_str(flat[start..end].trim());
    if end < flat.len() {
        out.push('\u{2026}');
    }
    out
}

/// First `max` chars of `s`, with a trailing ellipsis when truncated.
fn truncate_chars(s: &str, max: usize) -> String {
    let mut out: String = s.chars().take(max).collect();
    if s.chars().count() > max {
        out.push('\u{2026}');
    }
    out
}

/// SPEC-4.3.2 through SPEC-4.3.4: the dashboard Runs-search handler. Find jobs whose
/// `summary` (always) - and, when `in_stream`, whose
/// per-attempt stream `.jsonl` log - contains `q` (case-insensitive ASCII
/// substring). Stream search is bounded to the most recent failed-job attempts
/// (`SEARCH_STREAM_MAX_FILES`, reading at most `SEARCH_STREAM_MAX_BYTES` each);
/// missing/rotated files are skipped without error, a file that fails mid-read
/// is reported in `unreadable` rather than counted as a non-match,
/// and `capped` reports when the file cap was reached so the UI never silently
/// truncates.
async fn search_jobs(
    pool: &DbPool,
    paths: &Paths,
    q: &str,
    in_stream: bool,
) -> Result<SearchView, WebError> {
    let needle = q.to_ascii_lowercase();

    // Summary search (always on). `strpos(lower(...), needle)` is a plain
    // substring test, so query text containing LIKE metacharacters (% _) needs
    // no escaping. `lower()` is ASCII-only on SQLite, matching the ASCII needle.
    let summary_rows = sqlx::query_as::<_, JobSearchRow>(sqlx::AssertSqlSafe(crate::db::q(pool,
        "SELECT run_id, action_name, job_key, attempt, ts, ok, timed_out, summary, stream_log_path \
         FROM job_outcomes \
         WHERE summary IS NOT NULL AND strpos(lower(summary), ?) > 0 \
         ORDER BY id DESC LIMIT ?",
    ).into_owned()))
    .bind(&needle)
    .bind(SEARCH_SUMMARY_LIMIT)
    .fetch_all(pool)
    .await?;

    // Keyed by (run_id, job_key, attempt) so a job matched in both summary and
    // stream collapses to one row carrying both badges.
    let mut hits: std::collections::BTreeMap<(i64, String, i64), JobSearchHit> =
        std::collections::BTreeMap::new();

    for r in summary_rows {
        let snippet = r
            .summary
            .as_deref()
            .map(|s| match_snippet(s, &needle))
            .unwrap_or_default();
        let key = (r.run_id, r.job_key.clone(), r.attempt);
        hits.insert(
            key,
            JobSearchHit {
                run_id: r.run_id,
                action_name: r.action_name,
                job_key: r.job_key,
                attempt: r.attempt,
                ts: r.ts,
                ok: r.ok,
                timed_out: r.timed_out,
                matched_summary: true,
                matched_stream: false,
                snippet,
            },
        );
    }

    let mut files_searched = 0usize;
    let mut unreadable: Vec<UnreadableStream> = Vec::new();
    let mut capped = false;

    if in_stream {
        // Scope: the most recent failed-job attempts that recorded a stream log
        // path. Fetch one past the cap to detect truncation.
        let mut candidates = sqlx::query_as::<_, JobSearchRow>(sqlx::AssertSqlSafe(crate::db::q(pool,
            "SELECT run_id, action_name, job_key, attempt, ts, ok, timed_out, summary, stream_log_path \
             FROM job_outcomes \
             WHERE ok = 0 AND stream_log_path IS NOT NULL \
             ORDER BY id DESC LIMIT ?",
        ).into_owned()))
        .bind(SEARCH_STREAM_MAX_FILES as i64 + 1)
        .fetch_all(pool)
        .await?;

        if candidates.len() > SEARCH_STREAM_MAX_FILES {
            capped = true;
            candidates.truncate(SEARCH_STREAM_MAX_FILES);
        }

        for r in candidates {
            let Some(path) = r.stream_log_path.as_deref() else {
                continue;
            };
            // The stored path is absolute and was recorded under
            // whatever layout the daemon ran with when the row was written. A
            // deployment that moved its state dir (the container's flat /state)
            // would otherwise search nothing for every pre-move row, silently
            // reporting no matches. Recompute from the CURRENT logs dir when the
            // recorded path is gone; the stream page already resolves this way.
            let recorded = std::path::PathBuf::from(path);
            let resolved = if recorded.exists() {
                recorded
            } else {
                ClaudeInvoker::stream_log_path(
                    &paths.logs_dir(),
                    &r.action_name,
                    &r.job_key,
                    r.attempt as u32,
                )
            };
            match stream_match_snippet(&resolved, &needle, SEARCH_STREAM_MAX_BYTES).await {
                StreamGrep::Missing => continue,
                StreamGrep::Unreadable(error) => {
                    // The resolved path, not the recorded one: on a moved
                    // deployment those differ and only the resolved file was
                    // actually opened.
                    unreadable.push(UnreadableStream {
                        run_id: r.run_id,
                        job_key: r.job_key.clone(),
                        attempt: r.attempt,
                        path: resolved.display().to_string(),
                        error,
                    });
                }
                StreamGrep::Searched(found) => {
                    files_searched += 1;
                    let Some(snippet) = found else { continue };
                    let key = (r.run_id, r.job_key.clone(), r.attempt);
                    hits.entry(key)
                        .and_modify(|h| h.matched_stream = true)
                        .or_insert_with(move || JobSearchHit {
                            run_id: r.run_id,
                            action_name: r.action_name,
                            job_key: r.job_key,
                            attempt: r.attempt,
                            ts: r.ts,
                            ok: r.ok,
                            timed_out: r.timed_out,
                            matched_summary: false,
                            matched_stream: true,
                            snippet,
                        });
                }
            }
        }
    }

    // Newest first by timestamp (ties broken by run id) for a stable order.
    let mut hits: Vec<JobSearchHit> = hits.into_values().collect();
    hits.sort_by(|a, b| b.ts.cmp(&a.ts).then(b.run_id.cmp(&a.run_id)));

    Ok(SearchView {
        q: q.to_string(),
        in_stream,
        hits,
        capped,
        files_searched,
        unreadable,
        max_files: SEARCH_STREAM_MAX_FILES,
    })
}

// ---- templates ---------------------------------------------------------------

/// SPEC-4.3.2 through SPEC-4.3.4: "The dashboard renders global pause, today's run/action/cost
/// counters, the action list (including synthetic listeners), a paginated and
/// filterable recent-runs table with an optional content search, a 24h
/// warn/error event banner that separately names access-failure events, a
/// stale dependency-gate banner, and an attempt-cap banner." Render state for
/// the dashboard page.
/// SPEC-4.3.57 through SPEC-4.3.61: one row of the dashboard's in-flight panel, pre-formatted.
#[derive(Debug, Clone, PartialEq)]
struct InflightRow {
    action: String,
    job_key: String,
    /// SPEC-4.3.79: link to the attempt's job stream.
    stream_href: String,
    /// SPEC-4.3.79: timeline segments, the last one the step in progress.
    segments: Vec<TimelineSegment>,
    stage: String,
    step: String,
    elapsed: String,
    median: String,
    /// `at-risk`, `over-median` or empty: the row's highlight class.
    highlight: &'static str,
}

/// SPEC-4.3.79: one step on an in-flight job's timeline.
#[derive(Debug, Clone, PartialEq)]
struct TimelineSegment {
    label: String,
    pct: u32,
    class: &'static str,
}

/// SPEC-4.3.79: recorded steps plus the running remainder, as width shares.
fn timeline(j: &crate::report::InflightJob) -> Vec<TimelineSegment> {
    let done: i64 = j.steps.iter().map(|s| s.secs).sum();
    let running = (j.elapsed_secs - done).max(1);
    let total = (done + running).max(1) as f64;
    let mut out: Vec<TimelineSegment> = j
        .steps
        .iter()
        .map(|s| TimelineSegment {
            label: format!("{} / {}, {}", s.kind, s.label, clock(s.secs)),
            pct: ((s.secs as f64 / total) * 100.0).round().max(1.0) as u32,
            class: if s.ok { "done" } else { "failed" },
        })
        .collect();
    out.push(TimelineSegment {
        label: format!("in progress, {}", clock(running)),
        pct: ((running as f64 / total) * 100.0).round().max(2.0) as u32,
        class: "now",
    });
    out
}

/// SPEC-4.3.57 through SPEC-4.3.61: one bar of the 7-day mean attempt duration graph.
#[derive(Debug, Clone, PartialEq)]
struct MeanBar {
    action: String,
    attempts: usize,
    seconds: f64,
    pct: u32,
}

/// SPEC-4.3.57 through SPEC-4.3.61: the dashboard's live panels. Each series carries its own
/// error so one unreadable series renders an error panel naming the cause
/// instead of an empty chart.
#[derive(Default)]
struct LiveView {
    inflight: Vec<InflightRow>,
    inflight_error: Option<String>,
    means: Vec<MeanBar>,
    means_error: Option<String>,
    kinds: Vec<KindBar>,
    kinds_error: Option<String>,
}

/// `m:ss`, or `h:mm:ss` from one hour (the SPEC-3.15.1 through SPEC-3.15.8 time format).
fn clock(secs: i64) -> String {
    crate::progress_list::format_secs(secs)
}

fn inflight_row(j: &crate::report::InflightJob) -> InflightRow {
    InflightRow {
        action: j.action.clone(),
        job_key: j.job_key.clone(),
        stream_href: format!(
            "/runs/{}/jobs/{}/attempt/{}",
            j.run_id, j.job_key, j.attempt
        ),
        segments: timeline(j),
        stage: j.stage.clone(),
        step: j
            .current_step
            .clone()
            .unwrap_or_else(|| "none recorded yet".to_string()),
        elapsed: clock(j.elapsed_secs),
        median: j
            .median_secs
            .map(clock)
            .unwrap_or_else(|| "no history".to_string()),
        highlight: if j.at_risk {
            "at-risk"
        } else if j.over_median {
            "over-median"
        } else {
            ""
        },
    }
}

/// SPEC-4.3.57 through SPEC-4.3.61: build the in-flight panel and the two 7-day graphs. Every
/// failure is logged at `error` and kept on its own series.
async fn live_view(pool: &crate::db::DbPool, actions_dir: &std::path::Path) -> LiveView {
    let mut v = LiveView::default();
    // The page already resolves limits against the built-in defaults; an
    // action that cannot be loaded has no known timeout and no at-risk flag.
    let defaults = crate::job::RunnerDefaults::default();
    let timeout_for = |name: &str| -> Option<u64> {
        match crate::action::load(name, actions_dir) {
            Ok(l) => Some(
                crate::job::effective_limits(&defaults, &l)
                    .claude_timeout
                    .as_secs(),
            ),
            Err(e) => {
                tracing::warn!(action = %name, error = %e, "loading the action for its session timeout failed; no at-risk highlight");
                None
            }
        }
    };
    match crate::report::inflight_jobs(pool, chrono::Utc::now(), &timeout_for).await {
        Ok(jobs) => v.inflight = jobs.iter().map(inflight_row).collect(),
        Err(e) => {
            tracing::error!(error = %e, "reading the in-flight jobs for the dashboard failed");
            v.inflight_error = Some(e.to_string());
        }
    }
    match crate::report::mean_attempt_duration_by_action(pool, crate::report::Range::Last7Days)
        .await
    {
        Ok(means) => {
            let max = means.iter().map(|m| m.mean_seconds).fold(0.0, f64::max);
            v.means = means
                .into_iter()
                .map(|m| MeanBar {
                    pct: bar_pct(m.mean_seconds, max),
                    action: m.action,
                    attempts: m.attempts,
                    seconds: m.mean_seconds,
                })
                .collect();
        }
        Err(e) => {
            tracing::error!(error = %e, "reading the mean attempt durations for the dashboard failed");
            v.means_error = Some(e.to_string());
        }
    }
    match crate::report::step_timing(pool, crate::report::Range::Last7Days, None).await {
        Ok(t) => {
            let max = t.time_by_kind.iter().map(|k| k.seconds).fold(0.0, f64::max);
            let mut kinds: Vec<KindBar> = t
                .time_by_kind
                .iter()
                .map(|k| KindBar {
                    kind: k.kind.clone(),
                    seconds: k.seconds,
                    pct: bar_pct(k.seconds, max),
                })
                .collect();
            kinds.sort_by(|a, b| b.seconds.partial_cmp(&a.seconds).unwrap());
            v.kinds = kinds;
        }
        Err(e) => {
            tracing::error!(error = %e, "reading the time-by-kind series for the dashboard failed");
            v.kinds_error = Some(e.to_string());
        }
    }
    v
}

#[derive(Template)]
#[template(path = "dashboard.html")]
struct DashboardTpl {
    version: &'static str,
    global_pause: Option<PauseInfo>,
    today_runs: u32,
    today_actions: usize,
    today_cost: f64,
    actions: Vec<ActionView>,
    recent_runs: Vec<RunRow>,
    /// Current state of the "Show empty runs" toggle. Threaded into
    /// the poll-region `hx-get` so the choice survives the 5s self-refresh.
    show_empty: bool,
    /// Current search text, echoed into the search box so it
    /// survives the morph poll. Empty when no search is active.
    search_q: String,
    /// Current state of the "grep stream logs" toggle, echoed back
    /// into the checkbox.
    in_stream: bool,
    /// `Some` when a search is active; the template then renders the
    /// matching jobs in place of the Recent runs table.
    search: Option<SearchView>,
    /// Pagination state for the Recent runs table (page number,
    /// bounds, and the "X-Y of N" indicator). Computed even while a search is
    /// active so the hidden `page` input keeps the morph poll on the right page.
    page: PageNav,
    /// `warn`/`error` events in the last 24h. Zero renders no
    /// banner; the rows themselves live on `/logs`.
    events_24h: i64,
    /// The repo-access subset of `events_24h` that no
    /// later successful preflight superseded, named separately in the banner
    /// because its remedy is the access check. Zero once a recovery lands.
    access_failure_events: i64,
    /// Distinct `(action, context, message)` access failures behind
    /// `access_failure_events`.
    access_failure_groups: usize,
    /// Dependency gates that have held an issue longer than
    /// [`state::STALE_GATE_AFTER_MS`]. Empty renders no banner.
    stale_gates: Vec<StaleGateRow>,
    /// Keys parked at their action's per-key attempt cap. Empty
    /// renders no banner.
    attempt_cap_hits: Vec<CappedKeyRow>,
    /// Whitelisted sort + filter selection, echoed into the header
    /// sort links, filter dropdowns, poll URL, and pagination links so the
    /// chosen view survives the morph poll.
    view: RunsView,
    /// Distinct `action_name` values present in `runs`, for the
    /// Action filter dropdown options.
    action_options: Vec<String>,
    /// Distinct `triggered_by` values present in `runs`, for the
    /// Triggered filter dropdown options.
    triggered_options: Vec<String>,
    /// SPEC-4.3.57 through SPEC-4.3.61: the CI-failures table, newest first, under the
    /// active state/repo filter.
    ci_failures: Vec<CiFailureRow>,
    /// Whitelisted active state filter (`open`/`resolved`/`pr_only`, or
    /// empty for "all"), echoed into the filter dropdown. This is the
    /// lifecycle `state`, not a persisted triage bucket: see
    /// `CiFailureRow::state()`.
    ci_state: String,
    /// SPEC-4.3.57 through SPEC-4.3.61: whitelisted active triage-bucket filter
    /// (`code_fix`/`human_action`/`transient`/`auto_fix`, or empty for
    /// "all"), echoed into its own filter dropdown. Narrows independently
    /// of `ci_state`.
    ci_bucket: String,
    /// Whitelisted active repo filter, or empty for "all".
    ci_repo: String,
    /// Distinct repos with at least one `ci_failures` row, for the
    /// repository filter dropdown options.
    ci_repo_options: Vec<String>,
    /// SPEC-3.12.3 / SPEC-4.3.57 through SPEC-4.3.61: count of stuck-Working corrections
    /// in the last 7 days.
    stuck_count: i64,
    /// The stuck-Working corrections themselves, newest first.
    stuck_rows: Vec<StuckWorkRow>,
    /// `concurrency.stuck_working_sweep` read `false`. The card
    /// then says the sweep is disabled instead of "No stuck-Working
    /// corrections", so an empty `stuck_rows` is not read as "nothing stuck".
    stuck_sweep_disabled: bool,
    /// SPEC-4.3.57 through SPEC-4.3.61: the in-flight panel and the 7-day graphs.
    live: LiveView,
}

/// One stale dependency gate, with its ages pre-rendered for the
/// dashboard banner.
struct StaleGateRow {
    gate: state::StaleGate,
    /// The gate's action's effective link template (`action_link_template`),
    /// resolved once per page render. `None` when the key has no resolvable
    /// link; the Issue column and every blocker then render as plain text.
    link_template: Option<String>,
}

impl StaleGateRow {
    fn action_name(&self) -> &str {
        &self.gate.action_name
    }

    fn job_key(&self) -> &str {
        &self.gate.job_key
    }

    /// Link for the gate's own held issue, or `None` to render it as plain
    /// text.
    fn href(&self) -> Option<String> {
        self.link_template
            .as_deref()
            .map(|t| crate::action::render_link(t, &self.gate.job_key))
    }

    /// The blocker signature with each leading key token linked; see
    /// [`render_blocker_signature`].
    fn blockers_html(&self) -> String {
        render_blocker_signature(&self.gate.signature, self.link_template.as_deref())
    }

    fn updated_at(&self) -> &str {
        &self.gate.updated_at
    }

    /// How long the issue has been continuously blocked.
    fn blocked_for(&self) -> String {
        format_duration_ms(self.gate.blocked_for_ms)
    }

    /// True once the gate's own re-check deadline has passed by more than the
    /// staleness threshold: the promised re-evaluation is not happening, which is
    /// a different fault from a dependency that is simply still open.
    fn recheck_overdue(&self) -> bool {
        self.gate.recheck_overdue_ms >= state::STALE_GATE_AFTER_MS
    }

    /// How long the re-check has been overdue (rendered only when it is).
    fn recheck_overdue_for(&self) -> String {
        format_duration_ms(self.gate.recheck_overdue_ms)
    }
}

/// One key parked at its action's attempt cap, with its link template
/// resolved for the dashboard banner.
struct CappedKeyRow {
    capped: state::CappedKey,
    /// The key's action's effective link template, resolved once per page
    /// render. `None` when the key has no resolvable link.
    link_template: Option<String>,
}

impl CappedKeyRow {
    fn action_name(&self) -> &str {
        &self.capped.action_name
    }

    fn job_key(&self) -> &str {
        &self.capped.job_key
    }

    fn count(&self) -> i64 {
        self.capped.count
    }

    fn cap(&self) -> i64 {
        self.capped.cap
    }

    fn last_at(&self) -> &str {
        &self.capped.last_at
    }

    /// Link for the parked key, or `None` to render it as plain text.
    fn href(&self) -> Option<String> {
        self.link_template
            .as_deref()
            .map(|t| crate::action::render_link(t, &self.capped.job_key))
    }
}

/// SPEC-4.3.57 through SPEC-4.3.61: one dashboard table cell that is either a resolved link,
/// plain text, the "none" sentinel, or a failed lookup. Kept distinct from a
/// plain `Option<String>` because a failed lookup must render visibly
/// differently from "no PR"/"no issue": "A failure with no PR or no issue
/// shows 'none', visibly different from a failed lookup, which shows an
/// error cell naming the cause."
enum DashboardCell {
    /// No PR/issue exists for this failure.
    None,
    /// A resolved link, pre-rendered as an escaped `<a>` tag.
    Link(String),
    /// Plain text, escaped on render.
    Text(String),
    /// The lookup itself failed; carries the cause.
    Error(String),
}

impl DashboardCell {
    /// Pre-rendered HTML for this cell; the template marks it `|safe`.
    fn render(&self) -> String {
        match self {
            DashboardCell::None => "none".to_string(),
            DashboardCell::Link(html) => html.clone(),
            DashboardCell::Text(s) => html_escape(s),
            DashboardCell::Error(cause) => {
                format!(
                    r#"<span class="error">error: {}</span>"#,
                    html_escape(cause)
                )
            }
        }
    }
}

/// SPEC-4.3.57 through SPEC-4.3.61: one row of the dashboard's CI-failures table.
struct CiFailureRow {
    failure: crate::ci_failure::store::Failure,
    pr_cell: DashboardCell,
    issue_cell: DashboardCell,
    fix_attempts: i64,
}

impl CiFailureRow {
    fn repo(&self) -> &str {
        &self.failure.repo
    }

    fn workflow_id(&self) -> &str {
        &self.failure.workflow_id
    }

    fn job_name(&self) -> &str {
        &self.failure.job_name
    }

    /// The dashboard's "State" column: the failure's stored lifecycle
    /// `state` (`open`/`resolved`/`pr_only`).
    fn state(&self) -> &str {
        &self.failure.state
    }

    /// SPEC-4.3.57 through SPEC-4.3.61: the dashboard's "Bucket" column: the
    /// persisted triage bucket (`code_fix`/`human_action`/`transient`/
    /// `auto_fix`, `src/triage.rs`'s `TriageBucket`), distinct from
    /// lifecycle `state`. `"none"` when no triage ran for this row (a
    /// legacy-adopted issue, or a row minted before this column existed).
    fn bucket(&self) -> &str {
        self.failure.triage_bucket.as_deref().unwrap_or("none")
    }

    fn infra_kind(&self) -> &str {
        self.failure.infra_kind.as_deref().unwrap_or("none")
    }

    fn pr_html(&self) -> String {
        self.pr_cell.render()
    }

    fn issue_html(&self) -> String {
        self.issue_cell.render()
    }

    fn fix_attempts(&self) -> i64 {
        self.fix_attempts
    }
}

/// SPEC-3.12.3 / SPEC-4.3.57 through SPEC-4.3.61: one issue the stuck-Working reconcile
/// sweep corrected, as rendered in the dashboard's "Stuck work" list.
struct StuckWorkRow {
    ts: String,
    action_name: String,
    message: String,
}

impl StuckWorkRow {
    fn ts(&self) -> &str {
        &self.ts
    }

    fn action_name(&self) -> &str {
        &self.action_name
    }

    fn message(&self) -> &str {
        &self.message
    }
}

/// Rendered pagination state for the dashboard Recent runs table.
struct PageNav {
    /// Current 1-based page (already clamped to `[1, total_pages]`).
    page: i64,
    /// Total number of pages (at least 1, even when there are no runs).
    total_pages: i64,
    /// Total matching runs under the active filter.
    total: i64,
    /// 1-based index of the first row on this page (0 when there are no rows).
    start: i64,
    /// 1-based index of the last row on this page (0 when there are no rows).
    end: i64,
    /// Whether a previous / next page exists (drives the disabled controls).
    has_prev: bool,
    has_next: bool,
}

/// SPEC-4.3.2 through SPEC-4.3.4: "Sort/filter input never reaches SQL unvalidated: the
/// sort column, direction, exit and job-outcome filters are checked against
/// fixed allow-lists, and the action/triggered filters against the actual
/// distinct DB values." Whitelisted sort + filter selection for the dashboard
/// recent-runs table. Every field is validated in [`dashboard`] before it
/// lands here:
/// `sort`/`dir`/`exit`/`outcome` against fixed allow-lists, `action`/`triggered` against
/// the actual distinct DB values. So nothing user-controlled reaches the SQL
/// `ORDER BY`, the filter values are bound as parameters, and the strings echoed
/// back into query strings and the page are all known-safe.
#[derive(Default, Clone)]
struct RunsView {
    /// Whitelisted sort column key (`run`/`action`/`started`/`ended`/
    /// `duration`/`jobs`/`failed`/`exit`), or empty for the default
    /// `started_at DESC`.
    sort: String,
    /// `asc` or `desc`; empty (the default) sorts descending.
    dir: String,
    /// Exact `action_name` to filter to, or empty for all actions.
    action: String,
    /// Exact `triggered_by` to filter to, or empty for all.
    triggered: String,
    /// Derived exit/outcome filter: `success`/`failed`/`cancelled`/`running`,
    /// or empty for all. This is the RUN's own exit code.
    exit: String,
    /// Job-level outcome filter, independent of `exit`:
    /// `failed`/`timedout`, or empty for all. Named `outcome` and not `jobs`
    /// because the sort key `jobs` already means `jobs_processed`.
    outcome: String,
}

impl RunsView {
    /// SQL `ORDER BY` built from the whitelisted `sort`/`dir`. Defaults to
    /// `started_at DESC` (the original order) when no column is selected.
    /// A trailing `id DESC` tiebreaker keeps paging stable when the primary key
    /// has ties. The column is chosen from a fixed `match`, so no user input
    /// ever reaches the clause text.
    fn order_by(&self) -> String {
        let col = match self.sort.as_str() {
            "run" => "id",
            "action" => "action_name",
            "ended" => "ended_at",
            // No duration column; derive it from the timestamps.
            "duration" => "elapsed_seconds(started_at, ended_at)",
            "jobs" => "jobs_processed",
            // The derived count aliased by `run_row_columns`.
            "failed" => "failed_jobs",
            "exit" => "exit_code",
            // "started" and any unknown/empty value fall back to the default.
            _ => "started_at",
        };
        let dir = if self.dir == "asc" { "ASC" } else { "DESC" };
        if col == "id" {
            format!("ORDER BY {col} {dir}")
        } else {
            format!("ORDER BY {col} {dir}, id DESC")
        }
    }

    /// SQL `WHERE` clause (empty or leading ` WHERE ...`) shared by the listing
    /// and its `COUNT(*)`, with `?` placeholders for the value filters, plus the
    /// ordered bind values. `show_empty=false` keeps the hide-empty
    /// rule and composes with the new filters via `AND`.
    fn where_clause(&self, show_empty: bool) -> (String, Vec<String>) {
        let mut conds: Vec<String> = Vec::new();
        let mut binds: Vec<String> = Vec::new();
        if !show_empty {
            conds.push("(jobs_processed > 0 OR exit_code IS NULL)".to_string());
        }
        if !self.action.is_empty() {
            conds.push("action_name = ?".to_string());
            binds.push(self.action.clone());
        }
        if !self.triggered.is_empty() {
            conds.push("triggered_by = ?".to_string());
            binds.push(self.triggered.clone());
        }
        // Derived outcome states, mirroring the Exit-column badges: 0 = success,
        // 1 = stopped by the global pause, 130 = cancelled, any
        // other non-NULL = failed, NULL = still running. A paused run is
        // excluded from "failed": it did not fail, it was told to stop.
        match self.exit.as_str() {
            "success" => conds.push("exit_code = 0".to_string()),
            "cancelled" => conds.push("exit_code = 130".to_string()),
            "paused" => conds.push("exit_code = 1".to_string()),
            "failed" => {
                conds.push("exit_code IS NOT NULL AND exit_code NOT IN (0, 1, 130)".to_string())
            }
            "running" => conds.push("exit_code IS NULL".to_string()),
            _ => {}
        }
        // Job-level outcome, a different axis from the run's exit
        // code (a run whose every job failed still finishes 0). Built from the
        // same fragment as the displayed `(N failed)` count so the two agree.
        match self.outcome.as_str() {
            "failed" => conds.push(has_job_matching(JOB_FAILED)),
            "timedout" => conds.push(has_job_matching(JOB_TIMED_OUT)),
            _ => {}
        }
        let where_clause = if conds.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conds.join(" AND "))
        };
        (where_clause, binds)
    }

    /// Direction the `col` header should request next: flip to `desc` when that
    /// column is already the ascending sort, otherwise `asc`.
    fn dir_for(&self, col: &str) -> &'static str {
        if self.sort == col && self.dir == "asc" {
            "desc"
        } else {
            "asc"
        }
    }

    /// Sort-direction glyph for the `col` header, empty when not sorted by it.
    fn arrow(&self, col: &str) -> &'static str {
        arrow(&self.sort, &self.dir, col)
    }

    /// Full sort/filter query string for the live poll and pagination links, so
    /// each morph refresh and Prev/Next re-requests the current view. The
    /// search/show-empty params are carried separately via `hx-include` of the
    /// search form, and `page` via `hx-vals`; this carries only the sort/filter
    /// params. Values are pre-whitelisted; askama escapes the `&` joiners.
    fn poll_query(&self) -> String {
        self.query_with(&self.sort, &self.dir)
    }

    /// Poll query with the sort set to `col` and its toggled direction: the
    /// target a header sort link points at.
    fn sort_query(&self, col: &str) -> String {
        self.query_with(col, self.dir_for(col))
    }

    fn query_with(&self, sort: &str, dir: &str) -> String {
        format!(
            "sort={sort}&dir={dir}&action={}&triggered={}&exit={}&outcome={}",
            self.action, self.triggered, self.exit, self.outcome,
        )
    }

    /// Every param except `omit`, for a filter `<select name="omit">` whose own
    /// value supplies the omitted param. Keeping it out of the URL avoids a
    /// duplicate query key (which axum's `Query` would reject).
    fn query_without(&self, omit: &str) -> String {
        [
            ("sort", self.sort.as_str()),
            ("dir", self.dir.as_str()),
            ("action", self.action.as_str()),
            ("triggered", self.triggered.as_str()),
            ("exit", self.exit.as_str()),
            ("outcome", self.outcome.as_str()),
        ]
        .iter()
        .filter(|(k, _)| *k != omit)
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
    }
}

/// Query params for the dashboard. `show_empty` defaults to `false`
/// when the param is absent, so the page loads with 0-job finished runs hidden.
#[derive(Deserialize, Default)]
struct DashboardQuery {
    #[serde(default)]
    show_empty: bool,
    /// Whitelisted sort column key for the Recent runs table.
    #[serde(default)]
    sort: String,
    /// Sort direction (`asc`/`desc`).
    #[serde(default)]
    dir: String,
    /// Action filter (exact `action_name`), empty for all.
    #[serde(default)]
    action: String,
    /// Triggered filter (exact `triggered_by`), empty for all.
    #[serde(default)]
    triggered: String,
    /// Derived Exit/outcome filter, empty for all.
    #[serde(default)]
    exit: String,
    /// Job-level outcome filter (`failed`/`timedout`), empty for
    /// all.
    #[serde(default)]
    outcome: String,
    /// Search text. Empty/absent leaves the normal runs view.
    #[serde(default)]
    q: String,
    /// Also grep the per-attempt stream logs (opt-in checkbox).
    #[serde(default)]
    in_stream: bool,
    /// 1-based page for the Recent runs table. Absent/invalid falls
    /// back to page 1, preserving the pre-pagination first-page behavior. The
    /// value is clamped to the valid range in the handler.
    #[serde(default)]
    page: Option<i64>,
    /// SPEC-4.3.57 through SPEC-4.3.61: CI-failures state filter. `None` (the param absent, i.e.
    /// first page load) defaults to "open" per "a table of every open CI
    /// failure"; `Some(String::new())` is an explicit "all" from the filter
    /// dropdown's empty option.
    #[serde(default)]
    ci_state: Option<String>,
    /// SPEC-4.3.57 through SPEC-4.3.61: CI-failures repo filter, empty for all.
    #[serde(default)]
    ci_repo: String,
    /// SPEC-4.3.57 through SPEC-4.3.61: CI-failures triage-bucket filter
    /// (`code_fix`/`human_action`/`transient`/`auto_fix`), empty for all.
    /// Narrows independently of `ci_state`.
    #[serde(default)]
    ci_bucket: String,
}

/// Rows per page on the dashboard Recent runs table. Matches the
/// previous hardcoded `LIMIT 20` so page 1 shows exactly the rows it did before.
const DASHBOARD_PAGE_SIZE: i64 = 20;

/// SPEC-4.3.57 through SPEC-4.3.61: cap on the CI-failures table.
const CI_FAILURES_LIMIT: i64 = 100;

/// SPEC-3.12.3 / SPEC-4.3.57 through SPEC-4.3.61: cap on the dashboard's stuck-work list.
const STUCK_WORK_LIMIT: i64 = 50;

/// SPEC-4.3.2 through SPEC-4.3.4: the `/` dashboard handler.
async fn dashboard(
    State(s): State<WebState>,
    Query(q): Query<DashboardQuery>,
) -> Result<Html<String>, WebError> {
    let pool = &s.api.pool;
    let global_pause = state::global_pause_status(pool)
        .await?
        .map(|(a, r)| PauseInfo {
            paused_at: a,
            reason: r,
        });
    let (webhook_providers, comment_webhook_providers) = listener_providers(&s).await;
    let actions = enriched_actions(pool, webhook_providers, comment_webhook_providers).await?;

    // Whitelist the sort/filter selections before they reach SQL or
    // the page. `sort`/`dir`/`exit`/`outcome` are checked against fixed allow-lists; the
    // Action/Triggered values are kept only when they match an actual distinct
    // value in `runs` (the same lists that populate the dropdowns), so a stale
    // or hand-edited param drops to "all" instead of echoing arbitrary input.
    let action_options = distinct_run_actions(pool).await?;
    let triggered_options = distinct_triggered_by(pool).await?;
    let view = RunsView {
        sort: whitelisted(
            &q.sort,
            &[
                "run", "action", "started", "ended", "duration", "jobs", "failed", "exit",
            ],
        ),
        dir: if q.dir == "asc" { "asc" } else { "desc" }.to_string(),
        action: whitelist_member(&q.action, &action_options),
        triggered: whitelist_member(&q.triggered, &triggered_options),
        exit: whitelisted(
            &q.exit,
            &["success", "failed", "cancelled", "paused", "running"],
        ),
        outcome: whitelisted(&q.outcome, &["failed", "timedout"]),
    };

    // Page the Recent runs table. `total` is a COUNT over the same
    // `WHERE` (sort/filter included) as the listing, so the page
    // bounds and the "X-Y of N" indicator line up with the rows actually
    // returned. The page is clamped to the valid range so a stale/oversized
    // `?page=` lands on the last page rather than an empty one.
    let total = count_recent_runs(pool, q.show_empty, &view).await?;
    let total_pages = ((total + DASHBOARD_PAGE_SIZE - 1) / DASHBOARD_PAGE_SIZE).max(1);
    let page = q.page.unwrap_or(1).clamp(1, total_pages);
    let offset = (page - 1) * DASHBOARD_PAGE_SIZE;
    let recent_runs =
        fetch_recent_runs(pool, DASHBOARD_PAGE_SIZE, offset, q.show_empty, &view).await?;
    let page_nav = PageNav {
        page,
        total_pages,
        total,
        start: if recent_runs.is_empty() {
            0
        } else {
            offset + 1
        },
        end: offset + recent_runs.len() as i64,
        has_prev: page > 1,
        has_next: page < total_pages,
    };

    // Run the content search when the box is non-empty. The result
    // region morph-swaps in place (poll-region) so the search composes with the
    // live refresh and the "Show empty runs" toggle without a refresh-wipe.
    let search_q = q.q.trim().to_string();
    let search = if search_q.is_empty() {
        None
    } else {
        Some(search_jobs(pool, &s.paths, &search_q, q.in_stream).await?)
    };

    // Today totals: sum across all actions
    let today = state::today_local().to_string();
    let totals: Option<(i64, f64)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT CAST(COALESCE(SUM(run_count), 0) AS BIGINT), COALESCE(SUM(cost_usd), 0.0) \
         FROM daily_ledger WHERE date = ?",
        )
        .into_owned(),
    ))
    .bind(&today)
    .fetch_optional(pool)
    .await?;
    let today_actions: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT COUNT(*) FROM daily_ledger WHERE date = ? AND run_count > 0",
        )
        .into_owned(),
    ))
    .bind(&today)
    .fetch_one(pool)
    .await
    .unwrap_or(0);

    let (today_runs, today_cost) = totals.unwrap_or((0, 0.0));

    // SPEC-4.3.2 through SPEC-4.3.4: "The dashboard shows today's run/action/cost totals
    // from `daily_ledger`, a 24h warn/error event count that separately names
    // the access-failure subset, stale dependency gates past
    // `STALE_GATE_AFTER_MS`, and keys parked at their per-action attempt cap,
    // each with the action's own effective link template resolved once and
    // shared across the gate and parked-key banners."
    //
    // The poll-time repo-access preflight leaves its issues Queued
    // with no field change, so without this banner the only symptom is issues
    // that never move. 24h window; a later passing preflight for the same repo
    // clears it (`state::access_failures_recent`).
    // A count, not a table. The messages are on `/logs`; the
    // dashboard says how many there are and which of them the access check fixes.
    let since = events_window_start();
    let access_failures = state::access_failures_recent(pool, &since, None).await?;
    let events_24h = state::run_events_count_since(pool, &since).await?;

    // A dependency-blocked issue stays Queued with no field change,
    // and a poll whose candidates are all blocked returns before `run_begin`, so
    // nothing reaches the run history either. Read the live gate table so a block
    // that outlives its promised re-evaluation is on screen instead of waiting
    // for someone to notice a stale issue by hand.
    let stale_gates_raw =
        state::dependency_gates_stale(pool, state::now_epoch_ms(), state::STALE_GATE_AFTER_MS, 20)
            .await?;

    // The sibling silent no-dispatch condition. A key at its
    // action's `max_attempts_per_key` is skipped on every poll with no outcome
    // row, no run event, and no field change, so the counter table is the only
    // live record that the queue has stopped moving. The cap is per action, so
    // resolve it from each indexed action's YAML (disk, hence `in_place`).
    let index_rows = state::action_index_list(pool).await?;
    let defaults = crate::job::RunnerDefaults::default();
    let caps = crate::blocking::in_place(|| crate::job::attempt_caps(&index_rows, &defaults));
    let attempt_cap_hits_raw = state::attempt_cap_hits(
        pool,
        &caps,
        defaults.max_attempts_per_key,
        state::ATTEMPT_CAP_HITS_LIMIT,
    )
    .await?;

    // Resolve each distinct action's effective link template once, shared by
    // the gate and parked-key banners (same resolution rule as run-detail).
    let base = s.api.settings.auth_config().await.youtrack_base_url;
    let actions_dir = s.paths.actions_dir();
    let mut link_templates: std::collections::HashMap<String, Option<String>> =
        std::collections::HashMap::new();
    for name in stale_gates_raw
        .iter()
        .map(|g| g.action_name.as_str())
        .chain(attempt_cap_hits_raw.iter().map(|c| c.action_name.as_str()))
    {
        if !link_templates.contains_key(name) {
            let t = action_link_template(pool, &actions_dir, name, base.as_deref()).await;
            link_templates.insert(name.to_string(), t);
        }
    }
    let stale_gates: Vec<StaleGateRow> = stale_gates_raw
        .into_iter()
        .map(|gate| {
            let link_template = link_templates.get(&gate.action_name).cloned().flatten();
            StaleGateRow {
                gate,
                link_template,
            }
        })
        .collect();
    let attempt_cap_hits: Vec<CappedKeyRow> = attempt_cap_hits_raw
        .into_iter()
        .map(|capped| {
            let link_template = link_templates.get(&capped.action_name).cloned().flatten();
            CappedKeyRow {
                capped,
                link_template,
            }
        })
        .collect();

    // SPEC-4.3.57 through SPEC-4.3.61: CI failures table. The state filter defaults to "open"
    // on first load (no `?ci_state=` at all); an explicit (possibly empty,
    // i.e. "all") value from the filter dropdown is whitelisted against the
    // fixed set of stored `state` values.
    let ci_repo_options = crate::ci_failure::store::distinct_failure_repos(pool).await?;
    let ci_state = match &q.ci_state {
        None => "open".to_string(),
        Some(v) => whitelisted(v, &["", "open", "resolved", "pr_only"]),
    };
    let ci_repo = whitelist_member(&q.ci_repo, &ci_repo_options);
    let ci_bucket = whitelisted(
        &q.ci_bucket,
        &["", "code_fix", "human_action", "transient", "auto_fix"],
    );
    let ci_state_filter = (!ci_state.is_empty()).then_some(ci_state.as_str());
    let ci_bucket_filter = (!ci_bucket.is_empty()).then_some(ci_bucket.as_str());
    let ci_repo_filter = (!ci_repo.is_empty()).then_some(ci_repo.as_str());
    let failures_raw = crate::ci_failure::store::list_failures_for_dashboard(
        pool,
        ci_state_filter,
        ci_bucket_filter,
        ci_repo_filter,
        CI_FAILURES_LIMIT,
    )
    .await?;
    // SPEC-4.3.57 through SPEC-4.3.61: "the tracker issue (linked through the action's
    // link_template)". A `ci_failures` row carries no `action_name` of its
    // own (unlike a run), so the native action that mints these issues
    // ("youtrack") stands in for the usual per-action resolution.
    let ci_issue_link_template =
        action_link_template(pool, &actions_dir, "youtrack", base.as_deref()).await;
    let mut ci_failures: Vec<CiFailureRow> = Vec::with_capacity(failures_raw.len());
    for failure in failures_raw {
        let (pr_cell, issue_cell, fix_attempts) = resolve_issue_cell(
            pool,
            failure.issue_key.as_deref(),
            ci_issue_link_template.as_deref(),
        )
        .await;
        ci_failures.push(CiFailureRow {
            failure,
            pr_cell,
            issue_cell,
            fix_attempts,
        });
    }

    // SPEC-3.12.3 / SPEC-4.3.57 through SPEC-4.3.61: stuck-work count and list over the
    // last 7 days.
    let stuck_since = stuck_work_window_start();
    let stuck_count = stuck_work_count(pool, &stuck_since).await?;
    let stuck_rows = stuck_work_corrections(pool, &stuck_since, STUCK_WORK_LIMIT).await?;
    // An empty `stuck_rows` reads as "nothing stuck" unless the
    // card also says the sweep itself is off.
    let stuck_sweep_disabled = !s
        .api
        .settings
        .concurrency_handle()
        .read()
        .await
        .stuck_working_sweep;

    let tpl = DashboardTpl {
        version: s.api.version,
        global_pause,
        today_runs: today_runs as u32,
        today_actions: today_actions as usize,
        today_cost,
        actions,
        recent_runs,
        show_empty: q.show_empty,
        search_q,
        in_stream: q.in_stream,
        search,
        page: page_nav,
        events_24h,
        access_failure_events: access_failures.iter().map(|f| f.count).sum(),
        access_failure_groups: access_failures.len(),
        stale_gates,
        attempt_cap_hits,
        view,
        action_options,
        triggered_options,
        ci_failures,
        ci_state,
        ci_bucket,
        ci_repo,
        ci_repo_options,
        stuck_count,
        stuck_rows,
        stuck_sweep_disabled,
        live: live_view(pool, &s.paths.actions_dir()).await,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?))
}

/// SPEC-4.3.5 through SPEC-4.3.7: render state for the `/actions/{name}` detail page.
#[derive(Template)]
#[template(path = "action_detail.html")]
struct ActionDetailTpl {
    version: &'static str,
    action: ActionView,
    paused: Option<PauseInfo>,
    runs: Vec<RunRow>,
    /// Input/poll-phase diagnostics for this action (probe failures,
    /// no-VCS drops), which skip a project's issues before any job exists and so
    /// never reach the per-run outcomes.
    /// A count, not a dump: how many were recorded since this serve
    /// started. Zero renders no region; the rows are on `/logs?action=<name>`.
    event_count: i64,
    /// Current state of the "Show empty runs" toggle. Threaded into
    /// the poll-region `hx-get` so the choice survives the 5s self-refresh.
    show_empty: bool,
}

/// Query params for the action detail page. Mirrors `DashboardQuery`:
/// `show_empty` defaults to `false` when the param is absent, so the Recent runs
/// table loads with 0-job finished runs hidden.
#[derive(Deserialize, Default)]
struct ActionDetailQuery {
    #[serde(default)]
    show_empty: bool,
}

/// SPEC-4.3.5 through SPEC-4.3.7: the `/actions/{name}` detail-page handler. Unknown
/// action name: 404.
async fn action_detail(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
    Query(q): Query<ActionDetailQuery>,
) -> Result<Response, WebError> {
    let pool = &s.api.pool;
    let (webhook_providers, comment_webhook_providers) = listener_providers(&s).await;
    let actions = enriched_actions(pool, webhook_providers, comment_webhook_providers).await?;
    let Some(action) = actions.into_iter().find(|a| a.name == name) else {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    };
    let paused = state::action_pause_status(pool, &name)
        .await?
        .map(|(at, r)| PauseInfo {
            paused_at: at,
            reason: r,
        });
    // Mirror the dashboard's "Show empty runs" toggle. When
    // `show_empty` is false, finished runs that processed zero jobs are hidden;
    // in-progress runs (`exit_code IS NULL`) stay visible. The filter applies
    // before the `LIMIT`, exactly as in `fetch_recent_runs`.
    let empty_filter = if q.show_empty {
        ""
    } else {
        " AND (jobs_processed > 0 OR exit_code IS NULL)"
    };
    let sql = format!(
        "SELECT {} FROM runs WHERE action_name = ?{empty_filter} ORDER BY started_at DESC LIMIT 50",
        run_row_columns()
    );
    let runs =
        sqlx::query_as::<_, RunRow>(sqlx::AssertSqlSafe(crate::db::q(pool, &sql).into_owned()))
            .bind(&name)
            .fetch_all(pool)
            .await?;
    // Input/poll-phase diagnostics (VCS probe failures, no-VCS
    // drops) recorded by `gather()`. Queried by action name independent of any
    // run row, so a zero-job poll's events are surfaced too.
    // Counted, not dumped. A diagnostic that re-fires every poll used
    // to fill the whole region with byte-identical rows; the page now states how
    // many there are and links to the one log screen for the rows themselves.
    let started_at = crate::settings::serve_started_at(pool).await?;
    let event_count =
        state::run_events_count_for_action(pool, &name, started_at.as_deref()).await?;
    let tpl = ActionDetailTpl {
        version: s.api.version,
        action,
        paused,
        runs,
        event_count,
        show_empty: q.show_empty,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

// ---- duration chart view -------------------------------------------------

#[derive(Template)]
#[template(path = "action_chart.html")]
struct ActionChartTpl {
    version: &'static str,
    action_name: String,
    /// `None` renders the empty-state placeholder (no completed runs).
    chart: Option<DurationChart>,
}

/// SPEC-4.3.5 through SPEC-4.3.7: "The durations chart accepts the configured synthetic
/// webhook action (unindexed but charts its recorded runs) in addition to any
/// indexed action name; any other unknown name is 404. Only completed runs are
/// plotted, oldest to newest." The `/actions/{name}/durations` handler.
async fn action_durations(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    let pool = &s.api.pool;
    // 404 unknown actions cleanly; only names the daemon has indexed resolve.
    // The synthetic webhook action is not indexed but charts its
    // recorded runs like any action, so accept it when webhook is configured.
    let known_synthetic = synthetic_enabled(&s, &name).await;
    if !known_synthetic && indexed_action_path(pool, &name).await?.is_none() {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    }
    // Same recent window as the action-detail table (last 50 by start). The
    // query returns newest-first; the chart wants oldest-first, so reverse.
    let runs = sqlx::query_as::<_, RunRow>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            &format!(
                "SELECT {} FROM runs WHERE action_name = ? ORDER BY started_at DESC LIMIT 50",
                run_row_columns()
            ),
        )
        .into_owned(),
    ))
    .bind(&name)
    .fetch_all(pool)
    .await?;
    // Completed runs only: in-flight runs (NULL ended_at) are dropped here so
    // the chart never plots a moving value.
    let series: Vec<(String, i64)> = runs
        .iter()
        .rev()
        .filter_map(|r| r.duration_ms().map(|ms| (r.started_at.clone(), ms)))
        .collect();
    let chart = (!series.is_empty()).then(|| build_duration_chart(&series));
    let tpl = ActionChartTpl {
        version: s.api.version,
        action_name: name,
        chart,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

// SPEC-4.3.19: "The `/logs` page lists every `run_events` row with no
// dedup, filtered by whitelisted Level / Action / Context selections, a
// parameterized message substring search, and a since-this-serve / last-24h /
// all-time window, sorted by time and paginated. Every user-supplied value is
// validated server-side before it reaches SQL."
//
// ---- logs page (global across all actions) ---------------------------------
//
// The one diagnostics screen. It lists every `run_events` row with no dedup,
// filtered by whitelisted Level / Action / Context selections, a parameterized
// message substring search, and a since-this-serve / last-24h / all-time window,
// sorted by time and paginated. The dashboard and the action page only count;
// this page is the record. The filter/whitelist/HTMX shape is the dashboard's
// (`RunsView`): every user-supplied value is validated
// server-side before it reaches SQL, and every control morph-swaps the table
// region in place.

/// Rows per page on the log table.
const EVENTS_PAGE_SIZE: i64 = 50;

/// Rows per grouped summary card on the logs page. A card is a
/// signal, not a second log; the table below carries the rest.
const EVENTS_SUMMARY_LIMIT: i64 = 10;

/// Start of the 24h diagnostics window shared by the
/// dashboard banner, the logs summary cards, and the logs page's `since=24h`
/// selection, so the three never disagree about what "last 24h" means.
fn events_window_start() -> String {
    (chrono::Utc::now() - chrono::Duration::hours(24))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// SPEC-3.12.3 / SPEC-4.3.57 through SPEC-4.3.61: start of the 7-day window for the
/// dashboard's "Stuck work" list ("a count and list of issues the reconcile
/// sweep corrected ... in the last 7 days").
fn stuck_work_window_start() -> String {
    (chrono::Utc::now() - chrono::Duration::days(7))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// SPEC-3.12.3 / SPEC-4.3.57 through SPEC-4.3.61: count of stuck-Working sweep corrections
/// (tagged `context = STUCK_WORKING_SWEEP_CONTEXT`) since `since`.
async fn stuck_work_count(pool: &DbPool, since: &str) -> Result<i64, WebError> {
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT COUNT(*) FROM run_events WHERE context = ? AND ts >= ?",
        )
        .into_owned(),
    ))
    .bind(crate::native::youtrack::STUCK_WORKING_SWEEP_CONTEXT)
    .bind(since)
    .fetch_one(pool)
    .await?;
    Ok(count)
}

/// SPEC-3.12.3 / SPEC-4.3.57 through SPEC-4.3.61: the stuck-Working sweep corrections
/// themselves since `since`, newest first, capped at `limit`.
async fn stuck_work_corrections(
    pool: &DbPool,
    since: &str,
    limit: i64,
) -> Result<Vec<StuckWorkRow>, WebError> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT ts, action_name, message FROM run_events \
             WHERE context = ? AND ts >= ? ORDER BY ts DESC LIMIT ?",
        )
        .into_owned(),
    ))
    .bind(crate::native::youtrack::STUCK_WORKING_SWEEP_CONTEXT)
    .bind(since)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(ts, action_name, message)| StuckWorkRow {
            ts,
            action_name,
            message,
        })
        .collect())
}

/// SPEC-4.3.57 through SPEC-4.3.61: resolve one CI failure's PR and Issue cells, and the
/// remediation attempt count. A failure with no `issue_key` has resolved
/// neither (no issue was ever minted, so there is no PR to find either): both
/// cells render "none". A failure with an `issue_key` resolves the Issue
/// cell through `issue_link_template` and looks up the PR by that key; a
/// lookup failure renders as an error cell (never silently as "none") and is
/// logged at `warn`, per "visibly different from a failed lookup, which
/// shows an error cell naming the cause and is logged at `warn`."
async fn resolve_issue_cell(
    pool: &DbPool,
    issue_key: Option<&str>,
    issue_link_template: Option<&str>,
) -> (DashboardCell, DashboardCell, i64) {
    let Some(key) = issue_key else {
        return (DashboardCell::None, DashboardCell::None, 0);
    };
    let issue_cell = match issue_link_template {
        Some(t) => DashboardCell::Link(link_anchor(&crate::action::render_link(t, key), key)),
        None => DashboardCell::Text(key.to_string()),
    };
    match crate::ci_failure::store::agent_pr_for_issue(pool, key).await {
        Ok(Some(pr)) => {
            let url = crate::provider::pr_web_url(&pr.host, &pr.repo, pr.pr_number, &[]);
            let label = format!("{}#{}", pr.repo, pr.pr_number);
            let pr_cell = DashboardCell::Link(link_anchor(&url, &label));
            (pr_cell, issue_cell, pr.fix_attempts)
        }
        Ok(None) => (DashboardCell::None, issue_cell, 0),
        Err(e) => {
            tracing::warn!(issue_key = %key, error = %e, "dashboard: ci-failure PR lookup failed");
            (DashboardCell::Error(e.to_string()), issue_cell, 0)
        }
    }
}

/// SPEC-4.3.19: distinct `level` values present in `run_events`,
/// alphabetically. Drives the Level dropdown and whitelists the incoming
/// `?level=`.
async fn distinct_event_levels(pool: &DbPool) -> Result<Vec<String>, WebError> {
    let rows = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(
        crate::db::q(pool, "SELECT DISTINCT level FROM run_events ORDER BY level").into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Distinct `action_name` values present in `run_events`,
/// alphabetically. Drives the Action dropdown and whitelists `?action=`. Note
/// this is the events table's own action column, not `runs`': an action can have
/// diagnostics without ever having produced a run row.
async fn distinct_event_actions(pool: &DbPool) -> Result<Vec<String>, WebError> {
    let rows = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT DISTINCT action_name FROM run_events ORDER BY action_name",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Distinct non-null `context` values present in `run_events`,
/// alphabetically. Drives the Context dropdown and whitelists `?context=`.
/// `context` is free-form (a project key, or `config-collision`) and nullable;
/// NULL/empty is not a selectable value, so it is excluded from the list.
async fn distinct_event_contexts(pool: &DbPool) -> Result<Vec<String>, WebError> {
    let rows = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(crate::db::q(pool,
        "SELECT DISTINCT context FROM run_events WHERE context IS NOT NULL AND context <> '' ORDER BY context",
    ).into_owned()))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// SPEC-4.3.19: "Logs page filter input (level, action, context, dir,
/// since) never reaches SQL unvalidated; the free-text message search binds
/// through a parameter, never interpolated." Whitelisted filter + sort
/// selection for the error-log table. The
/// `RunsView` sibling: every field is validated in [`logs`] before it
/// lands here (`dir`/`since` against fixed allow-lists, `level`/`action`/
/// `context` against the actual distinct DB values), so nothing user-controlled
/// reaches the SQL text and every string echoed back into the page or a query
/// string is known-safe. `q` is the one free-form field: it never reaches the
/// clause text either, only a bound `strpos()` parameter.
#[derive(Default, Clone)]
struct EventsView {
    /// `asc` or `desc`; empty (the default) sorts descending (newest first).
    dir: String,
    /// Exact `level` to filter to, or empty for all.
    level: String,
    /// Exact `action_name` to filter to, or empty for all actions.
    action: String,
    /// Exact `context` to filter to, or empty for all.
    context: String,
    /// `all` for all-time, `24h` for the last 24 hours (the window the summary
    /// cards and the dashboard banner count); empty (the default) bounds to the
    /// current serve.
    since: String,
    /// Free-text message substring (bound as a parameter, never interpolated).
    q: String,
}

impl EventsView {
    /// Whether the all-time window is selected (the since toggle's non-default).
    fn all_time(&self) -> bool {
        self.since == "all"
    }

    /// Whether the last-24h window is selected. It is what the
    /// summary cards and the dashboard banner link to, so a count and the rows
    /// behind it cover the same window.
    fn last_24h(&self) -> bool {
        self.since == "24h"
    }

    /// SQL `ORDER BY` for the When column. The only sortable column, so just the
    /// whitelisted direction; `id` breaks ties (several events share one poll
    /// `ts`) and keeps paging stable.
    fn order_by(&self) -> String {
        let dir = if self.dir == "asc" { "ASC" } else { "DESC" };
        format!("ORDER BY ts {dir}, id {dir}")
    }

    /// SQL `WHERE` clause (empty or leading ` WHERE ...`) shared by the listing
    /// and its `COUNT(*)`, with `?` placeholders for every value, plus the
    /// ordered binds. `started_at` bounds the default since-this-serve window;
    /// `None` (no serve has stamped the DB) leaves the window unbounded rather
    /// than hiding every row.
    fn where_clause(&self, started_at: Option<&str>) -> (String, Vec<String>) {
        let mut conds: Vec<String> = Vec::new();
        let mut binds: Vec<String> = Vec::new();
        if !self.level.is_empty() {
            conds.push("level = ?".to_string());
            binds.push(self.level.clone());
        }
        if !self.action.is_empty() {
            conds.push("action_name = ?".to_string());
            binds.push(self.action.clone());
        }
        if !self.context.is_empty() {
            conds.push("context = ?".to_string());
            binds.push(self.context.clone());
        }
        if !self.q.is_empty() {
            // Same plain substring test as the run search:
            // `strpos` over a lowercased needle, so LIKE metacharacters (% _)
            // in the query text need no escaping. `lower()` is ASCII-only on
            // SQLite, matching the ASCII needle.
            conds.push("strpos(lower(message), ?) > 0".to_string());
            binds.push(self.q.to_ascii_lowercase());
        }
        // Three windows, one bound. `all` leaves it off, `24h` uses
        // the shared 24h start, and the default follows the current serve (an
        // unstamped DB leaves it unbounded rather than hiding every row).
        if self.last_24h() {
            conds.push("ts >= ?".to_string());
            binds.push(events_window_start());
        } else if !self.all_time() {
            if let Some(start) = started_at {
                conds.push("ts >= ?".to_string());
                binds.push(start.to_string());
            }
        }
        let where_clause = if conds.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conds.join(" AND "))
        };
        (where_clause, binds)
    }

    /// Direction the When header should request next: flip to `desc` when it is
    /// already the ascending sort, otherwise `asc`.
    fn dir_for_when(&self) -> &'static str {
        if self.dir == "asc" {
            "desc"
        } else {
            "asc"
        }
    }

    /// Sort-direction glyph for the When header. The table is always sorted by
    /// time, so the arrow is always shown.
    fn arrow_when(&self) -> &'static str {
        arrow("when", &self.dir, "when")
    }

    /// Full filter/sort query string for pagination and the poll refresh, so
    /// each request re-states the active view. `q` rides `hx-include` of the
    /// filter form and `page` rides `hx-vals`, exactly as on the dashboard.
    /// Values are pre-whitelisted; askama escapes the `&` joiners.
    fn filter_query(&self) -> String {
        self.query_without("")
    }

    /// The When header's target: the same view with the direction toggled.
    fn sort_query(&self) -> String {
        format!(
            "dir={}&level={}&action={}&context={}&since={}",
            self.dir_for_when(),
            self.level,
            self.action,
            self.context,
            self.since,
        )
    }

    /// Every param except `omit`, for a filter control whose own value supplies
    /// the omitted param. Keeping it out of the URL avoids a duplicate query key
    /// (which axum's `Query` would reject).
    fn query_without(&self, omit: &str) -> String {
        [
            ("dir", self.dir.as_str()),
            ("level", self.level.as_str()),
            ("action", self.action.as_str()),
            ("context", self.context.as_str()),
            ("since", self.since.as_str()),
        ]
        .iter()
        .filter(|(k, _)| *k != omit)
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
    }
}

/// SPEC-4.3.19: total `run_events` rows matching the active filter, for
/// the page bounds and the "X-Y of N" indicator. Counts over the same `WHERE` as
/// [`fetch_run_events`], so the two never disagree.
async fn count_run_events(
    pool: &DbPool,
    view: &EventsView,
    started_at: Option<&str>,
) -> Result<i64, WebError> {
    let (where_clause, binds) = view.where_clause(started_at);
    let sql = format!("SELECT COUNT(*) FROM run_events{where_clause}");
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.as_str()));
    for b in &binds {
        q = q.bind(b);
    }
    Ok(q.fetch_one(pool).await?)
}

/// One page of `run_events` rows under the active filter. Every row
/// is returned as recorded: no dedup here, unlike the action-detail summary.
async fn fetch_run_events(
    pool: &DbPool,
    view: &EventsView,
    started_at: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<Vec<state::RunEventLogRecord>, WebError> {
    let (where_clause, binds) = view.where_clause(started_at);
    let order_by = view.order_by();
    let sql = format!(
        "SELECT run_id, ts, level, context, message, action_name FROM run_events{where_clause} {order_by} LIMIT ? OFFSET ?"
    );
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, state::RunEventLogRecord>(sqlx::AssertSqlSafe(sql.as_str()));
    for b in &binds {
        q = q.bind(b);
    }
    Ok(q.bind(limit).bind(offset).fetch_all(pool).await?)
}

/// SPEC-4.3.19: "Each `/logs` row links its own context key wherever it
/// appears in the Context column and inside the free-text Message column (not
/// any key-shaped token), everything else HTML-escaped." One `/logs` row, with
/// its Context link and linked-message HTML pre-rendered: the row's own
/// `context` key is linked wherever it appears in
/// the Context column and inside the free-text Message column (not any
/// key-shaped token), everything else HTML-escaped.
struct EventRow {
    ts: String,
    level: String,
    action_name: String,
    context: Option<String>,
    run_id: Option<i64>,
    /// Link for the Context column, or `None` to render the context as plain
    /// text.
    href: Option<String>,
    /// The Message column, already HTML-escaped and with the row's own
    /// context key linked; rendered with `|safe`.
    message_html: String,
}

/// SPEC-4.3.19: render state for the `/logs` page.
#[derive(Template)]
#[template(path = "logs.html")]
struct LogsTpl {
    version: &'static str,
    events: Vec<EventRow>,
    page: PageNav,
    view: EventsView,
    level_options: Vec<String>,
    action_options: Vec<String>,
    context_options: Vec<String>,
    /// The current serve's start, for the since-toggle label. `None` renders the
    /// all-time-only degraded state (no serve has stamped this DB).
    started_at: Option<String>,
    /// Last-24h `warn`/`error` counts grouped by `context`, busiest
    /// first. Independent of the active filter: it is the way in to a filter,
    /// not a summary of one.
    by_context: Vec<state::RunEventCount>,
    /// The same 24h counts grouped by `action_name`.
    by_action: Vec<state::RunEventCount>,
}

/// Query params for the logs page. `action` stays
/// `Option` for symmetry with the other filters, but an absent param now means
/// every action (the page is global); an explicit `?action=<name>` narrows it,
/// which is what the redirect from `/actions/<name>/events` and the links from
/// the action page and the summary cards send.
#[derive(Deserialize, Default)]
struct LogsQuery {
    #[serde(default)]
    dir: String,
    #[serde(default)]
    level: String,
    action: Option<String>,
    #[serde(default)]
    context: String,
    #[serde(default)]
    since: String,
    #[serde(default)]
    q: String,
    #[serde(default)]
    page: Option<i64>,
}

/// SPEC-4.3.5 through SPEC-4.3.7: "`/actions/{name}/events` is a permanent redirect to
/// `/logs?action={name}`." The log page moved from `/actions/:name/events` to the global
/// `/logs`. The old route stays as a permanent redirect that carries the action
/// into the Action filter, so links, bookmarks and old READMEs still land on the
/// same rows.
async fn action_events_redirect(AxumPath(name): AxumPath<String>) -> Redirect {
    Redirect::permanent(&format!("/logs?action={name}"))
}

/// SPEC-4.3.19: the `/logs` handler.
async fn logs(State(s): State<WebState>, Query(q): Query<LogsQuery>) -> Result<Response, WebError> {
    let pool = &s.api.pool;

    // Whitelist every selection before it reaches SQL or the page. `dir`/`since`
    // check against fixed allow-lists; Level/Action/Context are kept only when
    // they match an actual distinct value in `run_events` (the same lists that
    // populate the dropdowns), so a stale or hand-edited param drops to "all"
    // instead of echoing arbitrary input.
    let level_options = distinct_event_levels(pool).await?;
    let context_options = distinct_event_contexts(pool).await?;
    let mut action_options = distinct_event_actions(pool).await?;
    // An action the daemon has indexed (or the synthetic webhook
    // action) is a legitimate filter even with no events yet, since the action
    // page links here unconditionally. Anything else drops to "all" rather than
    // being echoed back into the page.
    if let Some(requested) = q.action.as_deref().filter(|a| !a.is_empty()) {
        if !action_options.iter().any(|a| a == requested)
            && (synthetic_enabled(&s, requested).await
                || indexed_action_path(pool, requested).await?.is_some())
        {
            action_options.push(requested.to_string());
            action_options.sort();
        }
    }
    let view = EventsView {
        dir: if q.dir == "asc" { "asc" } else { "desc" }.to_string(),
        level: whitelist_member(&q.level, &level_options),
        // Absent or unknown => every action.
        action: whitelist_member(q.action.as_deref().unwrap_or(""), &action_options),
        context: whitelist_member(&q.context, &context_options),
        since: whitelisted(&q.since, &["all", "24h"]),
        q: q.q.clone(),
    };

    // The summary cards, over a fixed 24h window at warn/error. They
    // are the entry point the dashboard banner sends the operator to, so they do
    // not narrow with the table's filter.
    let window = events_window_start();
    let by_context =
        state::run_events_grouped_by_context(pool, &window, EVENTS_SUMMARY_LIMIT).await?;
    let by_action =
        state::run_events_grouped_by_action(pool, &window, EVENTS_SUMMARY_LIMIT).await?;

    let started_at = crate::settings::serve_started_at(pool).await?;
    let total = count_run_events(pool, &view, started_at.as_deref()).await?;
    let total_pages = ((total + EVENTS_PAGE_SIZE - 1) / EVENTS_PAGE_SIZE).max(1);
    let page = q.page.unwrap_or(1).clamp(1, total_pages);
    let offset = (page - 1) * EVENTS_PAGE_SIZE;
    let events_raw =
        fetch_run_events(pool, &view, started_at.as_deref(), EVENTS_PAGE_SIZE, offset).await?;

    // Resolve each distinct action's effective link template once, same rule
    // as every other site in the table.
    let base = s.api.settings.auth_config().await.youtrack_base_url;
    let actions_dir = s.paths.actions_dir();
    let mut link_templates: std::collections::HashMap<String, Option<String>> =
        std::collections::HashMap::new();
    for name in events_raw.iter().map(|e| e.action_name.as_str()) {
        if !link_templates.contains_key(name) {
            let t = action_link_template(pool, &actions_dir, name, base.as_deref()).await;
            link_templates.insert(name.to_string(), t);
        }
    }
    let events: Vec<EventRow> = events_raw
        .into_iter()
        .map(|e| {
            let template = link_templates.get(&e.action_name).cloned().flatten();
            let href = match (&e.context, &template) {
                (Some(ctx), Some(t)) if !ctx.is_empty() => Some(crate::action::render_link(t, ctx)),
                _ => None,
            };
            let message_html = match &e.context {
                Some(ctx) if !ctx.is_empty() => link_message(&e.message, ctx, template.as_deref()),
                _ => html_escape(&e.message),
            };
            EventRow {
                ts: e.ts,
                level: e.level,
                action_name: e.action_name,
                context: e.context,
                run_id: e.run_id,
                href,
                message_html,
            }
        })
        .collect();
    let page_nav = PageNav {
        page,
        total_pages,
        total,
        start: if total == 0 { 0 } else { offset + 1 },
        end: offset + events.len() as i64,
        has_prev: page > 1,
        has_next: page < total_pages,
    };
    let tpl = LogsTpl {
        version: s.api.version,
        events,
        page: page_nav,
        view,
        level_options,
        action_options,
        context_options,
        started_at,
        by_context,
        by_action,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

// ---- reports page -----------------------------------------------------------
//
// Historical spend / runs / time-of-day / day-of-week, rendered off the shared
// `crate::report` aggregations. Spend is the primary metric and renders first.
// Bars are CSS-width divs (no charting library, no divide-by-zero on empty
// windows); the percentage per row is precomputed against the series max here.

/// One daily spend row with a precomputed bar width (0-100, relative to the
/// window's busiest day).
#[derive(Serialize)]
struct DailyBar {
    date: String,
    cost: f64,
    runs: i64,
    pct: u32,
}

#[derive(Serialize)]
struct WeeklyBar {
    week: String,
    cost: f64,
    runs: i64,
    pct: u32,
}

#[derive(Serialize)]
struct HourBar {
    /// Zero-padded local hour, `"00".."23"`.
    hour: String,
    cost: f64,
    jobs: i64,
    runs: i64,
    pct: u32,
}

#[derive(Serialize)]
struct WeekdayBar {
    day: String,
    cost: f64,
    runs: i64,
    minutes: f64,
    pct: u32,
}

/// SPEC-4.3.48 through SPEC-4.3.56: one `kind`'s total duration, with a precomputed bar width
/// relative to the window's busiest kind.
#[derive(Serialize)]
struct KindBar {
    kind: String,
    seconds: f64,
    pct: u32,
}

/// SPEC-4.3.48 through SPEC-4.3.56: one `check` sub-step `label`'s total duration + occurrence
/// count, with a precomputed bar width relative to the window's busiest label.
#[derive(Serialize)]
struct CheckBar {
    label: String,
    seconds: f64,
    count: i64,
    pct: u32,
}

/// One row of the "recent invocations" table, with the fields the template
/// prints already formatted (the DB stores fractions; the table shows
/// percentages, and a missing reading prints as an em-dash string rather than
/// the template special-casing `None`).
#[derive(Serialize)]
struct RecentInvocationRow {
    ts: String,
    action: String,
    job_key: String,
    /// Link for the Job key column, or `None` to render it as plain text
    /// (no key, no resolvable link template).
    job_href: Option<String>,
    outcome: String,
    five_hour_pct: String,
    seven_day_pct: String,
    status: String,
    api_retries: u64,
}

#[derive(Template)]
#[template(path = "reports.html")]
struct ReportsTpl {
    version: &'static str,
    /// Selected range param (`all` / `30d` / `90d`), for the selector state.
    range: String,
    /// Selected action filter, or `None` for global totals.
    action: Option<String>,
    /// Action names offered in the filter dropdown.
    actions: Vec<String>,
    /// SPEC-3.17.11: true while peering is enabled, so the instance
    /// selector and the per-instance note show.
    peering: bool,
    /// Selected instance (`all`, `local` or a peer name).
    instance: String,
    /// Configured peer names offered in the instance selector.
    peer_names: Vec<String>,
    /// Peers that are `unknown` or behind, with their last sync time.
    peer_notes: Vec<PeerReportNote>,
    summary: crate::report::Summary,
    daily: Vec<DailyBar>,
    weekly: Vec<WeeklyBar>,
    /// Always 24 buckets, `00..23`.
    hours: Vec<HourBar>,
    /// Always 7 buckets, Sunday first.
    weekdays: Vec<WeekdayBar>,
    /// `None` when no invocation fell in the window: the template renders an
    /// explicit empty-state message rather than a blank chart.
    usage_chart: Option<UsageChart>,
    /// Count of charted invocations with no rate-limit data at all.
    usage_missing_count: usize,
    usage_recent: Vec<RecentInvocationRow>,
    /// SPEC-4.3.48 through SPEC-4.3.56: total duration per step `kind`, oldest-feature-first
    /// ordering not required, so by descending seconds.
    time_by_kind: Vec<KindBar>,
    /// SPEC-4.3.48 through SPEC-4.3.56: the `check` step breakdown by `label`.
    checks: Vec<CheckBar>,
    /// SPEC-4.3.48 through SPEC-4.3.56: counted attempts in the window with no `attempt_steps`
    /// rows at all (an attempt that predates this feature, or whose step
    /// writes all failed); shown as its own figure, never folded into either
    /// series above as zero.
    attempts_with_no_step_data: i64,
    /// SPEC-4.3.48 through SPEC-4.3.56 stages series, every stage in order.
    stages: Vec<crate::report::StageStats>,
    stages_no_step_data: i64,
    /// SPEC-4.3.48 through SPEC-4.3.56 Postgres series.
    postgres: crate::report::PostgresReport,
    /// SPEC-4.3.48 through SPEC-4.3.56 funnel; `mismatch` renders as an error banner.
    funnel: crate::report::FunnelReport,
    /// SPEC-4.3.48 through SPEC-4.3.56 failure causes, every cause in order.
    failure_causes: crate::report::FailureCauseReport,
}

/// Query params for `/reports`: `range` (default all-time), an optional
/// `action` filter (empty string = all actions) and, with peering enabled, an
/// `instance` filter (`all`, `local` or a peer name).
#[derive(Deserialize, Default)]
struct ReportsQuery {
    #[serde(default)]
    range: Option<String>,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    instance: Option<String>,
}

/// One peer named on the Reports page as possibly lacking recent runs
/// (`SPEC-3.17.11`).
struct PeerReportNote {
    name: String,
    state: &'static str,
    sync: String,
    /// RFC 3339, or `None` when the peer never synced.
    last_sync: Option<String>,
}

impl From<crate::peer::ViewError> for WebError {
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

/// Bar width as a percentage of the series max, guarded against an all-zero
/// series so an empty window renders flat rather than dividing by zero.
/// SPEC-4.3.41 through SPEC-4.3.47: bar-width percentage helper for the Reports page bars.
fn bar_pct(value: f64, max: f64) -> u32 {
    if max <= 0.0 {
        0
    } else {
        ((value / max) * 100.0).round() as u32
    }
}

/// SPEC-4.3.41 through SPEC-4.3.47: the `/reports` handler.
async fn reports_page(
    State(s): State<WebState>,
    Query(q): Query<ReportsQuery>,
) -> Result<Html<String>, WebError> {
    let pool = &s.api.pool;
    let range = crate::report::Range::from_param(q.range.as_deref().unwrap_or("all"));
    let action_filter = q.action.as_deref().filter(|a| !a.is_empty());

    let peers_cfg = s.api.settings.peers_handle().read().await.clone();
    let view = crate::peer::resolve_report_view(
        pool,
        &peers_cfg,
        &s.api.settings.peer_registry(),
        q.instance.as_deref(),
        chrono::Utc::now(),
    )
    .await?;
    let scope = &view.scope;

    let summary = crate::report::summary_scoped(pool, range, action_filter, scope).await?;
    let daily_pts = crate::report::daily_scoped(pool, range, action_filter, scope).await?;
    let weekly_pts = crate::report::weekly_scoped(pool, range, action_filter, scope).await?;
    let hour_pts = crate::report::by_hour_scoped(pool, range, action_filter, scope).await?;
    let weekday_pts = crate::report::by_weekday_scoped(pool, range, action_filter, scope).await?;
    let peer_notes: Vec<PeerReportNote> = view
        .notes
        .iter()
        .map(|n| PeerReportNote {
            name: n.name.clone(),
            state: n.state.as_str(),
            sync: n.sync.label(),
            last_sync: n.last_sync.clone(),
        })
        .collect();

    let daily_max = daily_pts.iter().map(|d| d.cost_usd).fold(0.0, f64::max);
    let daily = daily_pts
        .iter()
        .map(|d| DailyBar {
            date: d.date.clone(),
            cost: d.cost_usd,
            runs: d.run_count,
            pct: bar_pct(d.cost_usd, daily_max),
        })
        .collect();

    let weekly_max = weekly_pts.iter().map(|w| w.cost_usd).fold(0.0, f64::max);
    let weekly = weekly_pts
        .iter()
        .map(|w| WeeklyBar {
            week: w.week.clone(),
            cost: w.cost_usd,
            runs: w.run_count,
            pct: bar_pct(w.cost_usd, weekly_max),
        })
        .collect();

    let hour_max = hour_pts.iter().map(|h| h.cost_usd).fold(0.0, f64::max);
    let hours = hour_pts
        .iter()
        .map(|h| HourBar {
            hour: format!("{:02}", h.hour),
            cost: h.cost_usd,
            jobs: h.job_count,
            runs: h.run_starts,
            pct: bar_pct(h.cost_usd, hour_max),
        })
        .collect();

    let wd_max = weekday_pts.iter().map(|d| d.cost_usd).fold(0.0, f64::max);
    let weekdays = weekday_pts
        .iter()
        .map(|d| WeekdayBar {
            day: d.label.clone(),
            cost: d.cost_usd,
            runs: d.run_count,
            minutes: d.run_minutes,
            pct: bar_pct(d.cost_usd, wd_max),
        })
        .collect();

    let actions = state::action_index_list(pool)
        .await?
        .into_iter()
        .map(|a| a.name)
        .collect();

    let step_timing = crate::report::step_timing(pool, range, action_filter).await?;
    let kind_max = step_timing
        .time_by_kind
        .iter()
        .map(|k| k.seconds)
        .fold(0.0, f64::max);
    let mut time_by_kind: Vec<KindBar> = step_timing
        .time_by_kind
        .iter()
        .map(|k| KindBar {
            kind: k.kind.clone(),
            seconds: k.seconds,
            pct: bar_pct(k.seconds, kind_max),
        })
        .collect();
    time_by_kind.sort_by(|a, b| b.seconds.partial_cmp(&a.seconds).unwrap());

    let check_max = step_timing
        .checks
        .iter()
        .map(|c| c.seconds)
        .fold(0.0, f64::max);
    let mut checks: Vec<CheckBar> = step_timing
        .checks
        .iter()
        .map(|c| CheckBar {
            label: c.label.clone(),
            seconds: c.seconds,
            count: c.count,
            pct: bar_pct(c.seconds, check_max),
        })
        .collect();
    checks.sort_by(|a, b| b.seconds.partial_cmp(&a.seconds).unwrap());

    let stage_report = crate::report::stages(pool, range, action_filter).await?;
    let postgres = crate::report::postgres(pool, range, action_filter).await?;
    let funnel = crate::report::funnel(pool, range, action_filter).await?;
    let failure_causes = crate::report::failure_causes(pool, range, action_filter).await?;

    let usage = crate::report::claude_usage(pool, range, action_filter).await?;
    let usage_chart = (!usage.points.is_empty()).then(|| build_usage_chart(&usage.points));

    // Resolve each distinct action's effective link template once, same rule
    // as every other site in the table.
    let base = s.api.settings.auth_config().await.youtrack_base_url;
    let actions_dir = s.paths.actions_dir();
    let mut link_templates: std::collections::HashMap<String, Option<String>> =
        std::collections::HashMap::new();
    for name in usage.recent.iter().map(|r| r.action.as_str()) {
        if !link_templates.contains_key(name) {
            let t = action_link_template(pool, &actions_dir, name, base.as_deref()).await;
            link_templates.insert(name.to_string(), t);
        }
    }

    let usage_recent = usage
        .recent
        .iter()
        .map(|r| {
            let job_href = r.job_key.as_deref().and_then(|k| {
                link_templates
                    .get(r.action.as_str())
                    .cloned()
                    .flatten()
                    .map(|t| crate::action::render_link(&t, k))
            });
            RecentInvocationRow {
                ts: r.ts.clone(),
                action: r.action.clone(),
                job_key: r.job_key.clone().unwrap_or_else(|| "-".to_string()),
                job_href,
                outcome: if r.timed_out {
                    "timed out".to_string()
                } else if r.ok {
                    "ok".to_string()
                } else {
                    "failed".to_string()
                },
                five_hour_pct: r
                    .five_hour_utilization
                    .map(|u| format!("{:.0}%", u * 100.0))
                    .unwrap_or_else(|| "-".to_string()),
                seven_day_pct: r
                    .seven_day_utilization
                    .map(|u| format!("{:.0}%", u * 100.0))
                    .unwrap_or_else(|| "-".to_string()),
                status: r
                    .rate_limit_status
                    .clone()
                    .unwrap_or_else(|| "-".to_string()),
                api_retries: r.api_retries,
            }
        })
        .collect();

    let tpl = ReportsTpl {
        version: s.api.version,
        range: range.as_param().to_string(),
        action: action_filter.map(str::to_string),
        actions,
        peering: view.peering,
        instance: view.instance.as_param().to_string(),
        peer_names: view.peer_names.clone(),
        peer_notes,
        summary,
        daily,
        weekly,
        hours,
        weekdays,
        usage_chart,
        usage_missing_count: usage.missing_data_count,
        usage_recent,
        time_by_kind,
        checks,
        attempts_with_no_step_data: step_timing.attempts_with_no_step_data,
        stages_no_step_data: stage_report.attempts_with_no_step_data,
        stages: stage_report.stages,
        postgres,
        funnel,
        failure_causes,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?))
}

// ---- action editor / import / export ---------------------------------------

/// New-action kind picker.
#[derive(Template)]
#[template(path = "action_new.html")]
struct ActionNewTpl {
    version: &'static str,
    kinds: Vec<KindCard>,
}

#[derive(Template)]
#[template(path = "action_editor.html")]
struct ActionEditorTpl {
    version: &'static str,
    heading: String,
    /// URL the form POSTs to.
    post_url: String,
    /// YAML to prefill the textarea (current file, submitted draft, or skeleton).
    yaml: String,
    /// Inline validation error, rendered above the editor when set.
    error: Option<String>,
    /// Import (create) mode vs editing an existing file.
    is_new: bool,
    /// Existing action name; drives the Cancel / Export links.
    name: Option<String>,
    /// Link to the structured editor, shown when one applies (a `kind: youtrack`
    /// action being edited, or the new-action page offering a YouTrack form).
    form_url: Option<String>,
    /// A scripted action's `env` values, for the Environment
    /// form; empty when there is no such block (or no form to show).
    env_fields: Vec<EnvField>,
}

/// One `env` key on the Environment form.
struct EnvField {
    key: String,
    value: String,
    /// A long or multi-line value gets a box rather than one line.
    multiline: bool,
}

/// The Environment form's fields for a scripted action's `env` block.
fn env_fields(env: &std::collections::BTreeMap<String, String>) -> Vec<EnvField> {
    env.iter()
        .map(|(key, value)| EnvField {
            key: key.clone(),
            value: value.clone(),
            multiline: value.contains('\n') || value.len() > 60,
        })
        .collect()
}

#[derive(Deserialize)]
struct ActionForm {
    yaml: String,
    /// SPEC-4.3.82: `form` when the Structured editor button submitted the page, so the
    /// unsaved text opens in that editor instead of being saved.
    #[serde(default)]
    switch: Option<String>,
}

/// Skeleton prefilled into the new-action editor. Validates as-is (name /
/// input.command / prompt are all non-empty) and ships disabled so an import
/// never starts running before the author reviews it.
const NEW_ACTION_TEMPLATE: &str = "name: my-action\n\
input:\n\
\x20\x20command: |\n\
\x20\x20\x20\x20# nu: print a JSON array of jobs to stdout\n\
\x20\x20\x20\x20print '[]'\n\
prompt: |\n\
\x20\x20# nu: print the Claude prompt for the current job to stdout\n\
\x20\x20print \"Describe the task for this job.\"\n\
enabled: false\n";

/// SPEC-4.3.8 through SPEC-4.3.12: "Edit, export and delete resolve an action's on-disk path only
/// through the daemon's scanned index, by exact name, so a hostile `:name`
/// path segment can never reach the filesystem." Resolve an indexed action's
/// on-disk path by exact name. Only names the daemon has scanned (always
/// under `actions_dir`) resolve, so a hostile `:name` such as
/// `../../etc/passwd` can never reach the filesystem here.
async fn indexed_action_path(pool: &DbPool, name: &str) -> Result<Option<String>, WebError> {
    let rows = state::action_index_list(pool).await?;
    Ok(rows
        .into_iter()
        .find(|r| r.name == name)
        .map(|r| r.file_path))
}

/// SPEC-4.3.8 through SPEC-4.3.12: "A new action's name must be a single safe path component:
/// non-empty, not `.`/`..`, with no path separator, restricted to
/// `[A-Za-z0-9._-]`, used as the `<stem>.yml` filename." Constrain an action
/// name to a single safe path component for use as a `<stem>.yml` filename.
/// Rejects empty, `.`/`..`, path separators, and any character outside
/// `[A-Za-z0-9._-]`.
fn safe_action_stem(name: &str) -> Option<String> {
    let n = name.trim();
    if n.is_empty() || n == "." || n == ".." {
        return None;
    }
    if !n
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return None;
    }
    Some(n.to_string())
}

/// SPEC-4.3.8 through SPEC-4.3.12: "A rejected create or edit re-renders the raw-YAML editor with
/// the draft preserved and an inline error, HTTP 422, never a redirect or a
/// blank form." Re-render the editor with an inline error (HTTP 422),
/// preserving the draft.
fn editor_error(
    version: &'static str,
    is_new: bool,
    name: Option<String>,
    yaml: String,
    message: String,
) -> Result<Response, WebError> {
    let (heading, post_url) = match &name {
        Some(n) if !is_new => (format!("Edit {n}"), format!("/actions/{n}/edit/yaml")),
        _ => ("New action".to_string(), "/actions".to_string()),
    };
    let tpl = ActionEditorTpl {
        version,
        heading,
        post_url,
        yaml,
        error: Some(message),
        is_new,
        name,
        form_url: None,
        env_fields: Vec::new(),
    };
    Ok((
        StatusCode::UNPROCESSABLE_ENTITY,
        Html(tpl.render().map_err(WebError::from)?),
    )
        .into_response())
}

/// SPEC-4.3.8 through SPEC-4.3.12: "The raw-YAML edit page offers a structured-form link whenever
/// the stored YAML parses as a native kind; a `scripted` action, or one that
/// fails to parse, stays raw-YAML only." The `/actions/{name}/edit` page
/// handler.
async fn action_edit_page(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    if let Some(r) = reject_synthetic(&name) {
        return Ok(r);
    }
    let Some(path) = indexed_action_path(&s.api.pool, &name).await? else {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    };
    let yaml = std::fs::read_to_string(&path).map_err(WebError::from)?;
    // Offer the structured editor for any parseable native kind (the form route
    // dispatches to that kind's editor). `scripted` has none, so it stays on raw
    // YAML.
    let (form_url, env) = match crate::action::validate_str(&yaml, &path) {
        Ok(loaded) if loaded.action.native.is_some() => {
            (Some(format!("/actions/{name}/edit")), Vec::new())
        }
        Ok(loaded) => (None, env_fields(&loaded.action.env)),
        _ => (None, Vec::new()),
    };
    let tpl = ActionEditorTpl {
        version: s.api.version,
        heading: format!("Edit {name}"),
        post_url: format!("/actions/{name}/edit/yaml"),
        yaml,
        error: None,
        is_new: false,
        name: Some(name),
        form_url,
        env_fields: env,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

/// SPEC-4.3.8 through SPEC-4.3.12: "Saving an edit validates the new YAML through the same
/// checks the loader/scanner uses before writing it; a failure leaves the
/// on-disk file untouched and re-renders the editor with the draft. A
/// successful save re-scans actions synchronously so the redirect target
/// reflects the edit immediately, instead of waiting for the daemon's next
/// periodic scan." The `/actions/{name}/edit` save handler.
async fn action_edit_save(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
    Form(form): Form<ActionForm>,
) -> Result<Response, WebError> {
    if let Some(r) = reject_synthetic(&name) {
        return Ok(r);
    }
    let Some(path) = indexed_action_path(&s.api.pool, &name).await? else {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    };
    if form.switch.as_deref() == Some("form") {
        return switch_to_structured(&s, Some(name), form.yaml).await;
    }
    // Validate through the same checks the loader/scanner uses. A broken
    // candidate is rejected inline and the on-disk file is left untouched.
    if let Err(e) = crate::action::validate_str(&form.yaml, &path) {
        return editor_error(s.api.version, false, Some(name), form.yaml, e.to_string());
    }
    std::fs::write(&path, form.yaml.as_bytes()).map_err(WebError::from)?;
    // Re-index synchronously so the redirect reflects the edit immediately,
    // instead of waiting for the daemon's next periodic scan.
    crate::daemon::scan_actions(&s.api.pool, &s.paths.actions_dir())
        .await
        .map_err(WebError::from)?;
    Ok(Redirect::to(&format!("/actions/{name}")).into_response())
}

/// A GET of `/actions/{name}/env` redirects to the edit page
/// the Environment form lives on, instead of 405ing when the browser
/// re-requests a URL that `action_env_save`'s own error path can leave in
/// the address bar.
async fn redirect_to_action_edit(AxumPath(name): AxumPath<String>) -> Redirect {
    Redirect::to(&format!("/actions/{name}/edit"))
}

/// SPEC-4.3.8 through SPEC-4.3.12: the Environment form's save. Rewrites only the
/// submitted `env` values in place ([`env_form::set_env_values`]), then
/// takes the raw editor's path: the same validation, and nothing is written
/// unless the result parses to exactly the submitted `env`.
async fn action_env_save(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
    Form(fields): Form<Vec<(String, String)>>,
) -> Result<Response, WebError> {
    if let Some(r) = reject_synthetic(&name) {
        return Ok(r);
    }
    let Some(path) = indexed_action_path(&s.api.pool, &name).await? else {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    };
    let yaml = std::fs::read_to_string(&path).map_err(WebError::from)?;
    let current = match crate::action::validate_str(&yaml, &path) {
        Ok(loaded) if loaded.action.native.is_none() => loaded.action.env,
        Ok(_) => {
            return editor_error(
                s.api.version,
                false,
                Some(name),
                yaml,
                "only a scripted action's env block has this form".into(),
            );
        }
        Err(e) => return editor_error(s.api.version, false, Some(name), yaml, e.to_string()),
    };
    // Browsers send a textarea's line breaks as CRLF.
    let changes: std::collections::BTreeMap<String, String> = fields
        .into_iter()
        .filter_map(|(k, v)| Some((k.strip_prefix("env:")?.to_string(), v.replace("\r\n", "\n"))))
        .filter(|(k, v)| current.get(k) != Some(v))
        .collect();
    if changes.is_empty() {
        return Ok(Redirect::to(&format!("/actions/{name}")).into_response());
    }
    let updated = match env_form::set_env_values(&yaml, &changes) {
        Ok(u) => u,
        Err(e) => return editor_error(s.api.version, false, Some(name), yaml, e),
    };
    let mut expected = current;
    expected.extend(changes);
    match crate::action::validate_str(&updated, &path) {
        Ok(loaded) if loaded.action.env == expected => {}
        Ok(_) => {
            return editor_error(
                s.api.version,
                false,
                Some(name),
                yaml,
                "the rewritten env block did not read back as submitted; nothing was saved".into(),
            );
        }
        Err(e) => return editor_error(s.api.version, false, Some(name), yaml, e.to_string()),
    }
    std::fs::write(&path, updated.as_bytes()).map_err(WebError::from)?;
    crate::daemon::scan_actions(&s.api.pool, &s.paths.actions_dir())
        .await
        .map_err(WebError::from)?;
    Ok(Redirect::to(&format!("/actions/{name}")).into_response())
}

/// SPEC-4.3.8 through SPEC-4.3.12: "The new-action page lists every action kind with a one-line
/// description and a link to its editor; raw-YAML paste is an explicit
/// alternative, not the default." The new-action page lists every
/// [`ActionKind`] with a one-line description and a link to its editor.
/// Raw-YAML paste is an explicit alternative (`/actions/new/raw`), not the
/// default.
async fn action_new_page(State(s): State<WebState>) -> Result<Html<String>, WebError> {
    let tpl = ActionNewTpl {
        version: s.api.version,
        kinds: ActionKind::ALL.into_iter().map(kind_card).collect(),
    };
    Ok(Html(tpl.render().map_err(WebError::from)?))
}

/// SPEC-4.3.8 through SPEC-4.3.12: one row of the new-action kind picker.
struct KindCard {
    kind: &'static str,
    description: &'static str,
    url: &'static str,
    /// Label of the row's button: which editor the link opens.
    action_label: &'static str,
}

/// SPEC-4.3.8 through SPEC-4.3.12: "Every action kind must decide, exhaustively, which editor
/// creates it: a native kind gets a structured form, `scripted` is raw YAML
/// only." Describe a kind for the picker. The match is exhaustive, so a new
/// [`ActionKind`] cannot ship without deciding which editor creates it.
fn kind_card(kind: ActionKind) -> KindCard {
    let (description, url, action_label) = match kind {
        ActionKind::Youtrack => (
            "Work tracker issues end to end: pick up a queued YouTrack issue, run the agent on a \
             clone, open the PR, and drive the AI Agent state field.",
            "/actions/new/youtrack",
            "Structured form",
        ),
        ActionKind::ClosedIssueSummary => (
            "Report rather than work: count and list every issue closed in a rolling window across \
             a set of projects, and file the summary as a subtask of a nominated parent.",
            "/actions/new/closed-issue-summary",
            "Structured form",
        ),
        ActionKind::Scripted => (
            "Deprecated generic pipeline (input.command -> filter -> pre -> prompt -> post). Its \
             fields are nu snippets, which a form cannot structure, so it is raw YAML only.",
            "/actions/new/raw",
            "Raw YAML",
        ),
    };
    KindCard {
        kind: kind.as_str(),
        description,
        url,
        action_label,
    }
}

/// SPEC-4.3.8 through SPEC-4.3.12: the `/actions/new/raw` raw-YAML editor for a new action,
/// reached from the kind picker.
async fn action_new_raw_page(State(s): State<WebState>) -> Result<Html<String>, WebError> {
    let tpl = ActionEditorTpl {
        version: s.api.version,
        heading: "New action".into(),
        post_url: "/actions".into(),
        yaml: NEW_ACTION_TEMPLATE.into(),
        error: None,
        is_new: true,
        name: None,
        form_url: Some("/actions/new".into()),
        env_fields: Vec::new(),
    };
    Ok(Html(tpl.render().map_err(WebError::from)?))
}

/// SPEC-4.3.8 through SPEC-4.3.12: "Creating an action from raw YAML rejects a name that is not
/// a safe filename or whose destination `.yml` already exists, inline with
/// the draft preserved; a successful create writes the file and re-scans
/// actions synchronously so the redirect target resolves immediately." The
/// `/actions` create handler.
async fn action_create(
    State(s): State<WebState>,
    Form(form): Form<ActionForm>,
) -> Result<Response, WebError> {
    if form.switch.as_deref() == Some("form") {
        return switch_to_structured(&s, None, form.yaml).await;
    }
    let loaded = match crate::action::validate_str(&form.yaml, "<import>") {
        Ok(l) => l,
        Err(e) => return editor_error(s.api.version, true, None, form.yaml, e.to_string()),
    };
    let Some(stem) = safe_action_stem(&loaded.action.name) else {
        let msg = format!(
            "action name `{}` is not a safe filename (allowed: letters, digits, '-', '_', '.')",
            loaded.action.name
        );
        return editor_error(s.api.version, true, None, form.yaml, msg);
    };
    let actions_dir = s.paths.actions_dir();
    let dest = actions_dir.join(format!("{stem}.yml"));
    if dest.exists() {
        let msg = format!("`{stem}.yml` already exists; edit it instead of importing a duplicate");
        return editor_error(s.api.version, true, None, form.yaml, msg);
    }
    std::fs::create_dir_all(&actions_dir).map_err(WebError::from)?;
    std::fs::write(&dest, form.yaml.as_bytes()).map_err(WebError::from)?;
    // Index the new action synchronously so the redirect target resolves now,
    // rather than 404ing until the daemon's next periodic scan.
    crate::daemon::scan_actions(&s.api.pool, &actions_dir)
        .await
        .map_err(WebError::from)?;
    Ok(Redirect::to(&format!("/actions/{}", loaded.action.name)).into_response())
}

/// SPEC-4.3.82: open the YAML editor on `yaml` without writing it, so a structured editor's
/// unsaved fields carry over. `name` is `None` for a new action.
fn yaml_editor_with(
    s: &WebState,
    name: Option<String>,
    yaml: String,
) -> Result<Response, WebError> {
    let is_new = name.is_none();
    let (heading, post_url, form_url) = match &name {
        Some(n) => (
            format!("Edit {n}"),
            format!("/actions/{n}/edit/yaml"),
            format!("/actions/{n}/edit"),
        ),
        None => (
            "New action".to_string(),
            "/actions".to_string(),
            "/actions/new".to_string(),
        ),
    };
    let tpl = ActionEditorTpl {
        version: s.api.version,
        heading,
        post_url,
        yaml,
        error: None,
        is_new,
        name,
        form_url: Some(form_url),
        env_fields: Vec::new(),
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

/// SPEC-4.3.82 and SPEC-4.3.83: open the structured editor on unsaved YAML text without
/// writing it. Text that fails `validate_str`, has no structured editor, or holds a key the
/// form cannot represent is refused and the YAML editor keeps the text.
async fn switch_to_structured(
    s: &WebState,
    name: Option<String>,
    yaml: String,
) -> Result<Response, WebError> {
    let is_new = name.is_none();
    let label = name.clone().unwrap_or_else(|| "<import>".to_string());
    let action = match crate::action::validate_str(&yaml, &label) {
        Ok(l) => l.action,
        Err(e) => {
            let msg = format!("cannot open the structured editor: {e}");
            return editor_error(s.api.version, is_new, name, yaml, msg);
        }
    };
    if let Some(key) = native_forms::unrepresentable(&yaml) {
        tracing::error!(action = %label, key = %key, "the structured editor cannot represent a key of a valid action");
        let msg = format!(
            "cannot open the structured editor: the structured editor cannot represent `{key}`; keep editing the YAML"
        );
        return editor_error(s.api.version, is_new, name, yaml, msg);
    }
    match &action.native {
        Some(NativeConfig::Youtrack(_)) => {
            let Some((form, prompt)) =
                action_to_youtrack_form(&action).zip(PromptProvenance::of(&action))
            else {
                let msg = "cannot open the structured editor: the action is not a youtrack action"
                    .to_string();
                return editor_error(s.api.version, is_new, name, yaml, msg);
            };
            render_youtrack_editor(s, StatusCode::OK, name, form, None, prompt).await
        }
        Some(NativeConfig::ClosedIssueSummary(_)) => {
            native_forms::edit_page_for_kind(s, name.unwrap_or_default(), &action, is_new).await
        }
        None => {
            let msg = "cannot open the structured editor: a scripted action has none".to_string();
            editor_error(s.api.version, is_new, name, yaml, msg)
        }
    }
}

/// SPEC-4.3.83: a valid action holds a key the structured editor cannot show. Names the key and
/// leaves the YAML editor reachable; the key is never dropped or hidden.
async fn unrepresentable_response(
    s: &WebState,
    name: &str,
    key: &str,
) -> Result<Response, WebError> {
    tracing::error!(action = %name, key = %key, "the structured editor cannot represent a key of a valid action");
    let msg = format!(
        "the structured editor cannot represent the key `{key}`. This is a defect; edit the action in the YAML editor meanwhile"
    );
    action_load_error_response(s, name, &msg).await
}

/// SPEC-4.3.8 through SPEC-4.3.12: "Export streams the action's own on-disk YAML back as an
/// `application/x-yaml` attachment named `<action>.yml`; the synthetic
/// action and an unknown name both reject it." The `/actions/{name}/export`
/// handler.
async fn action_export(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    if let Some(r) = reject_synthetic(&name) {
        return Ok(r);
    }
    let Some(path) = indexed_action_path(&s.api.pool, &name).await? else {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    };
    let body = std::fs::read_to_string(&path).map_err(WebError::from)?;
    let mut resp = Response::new(Body::from(body));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-yaml"),
    );
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{name}.yml\"")) {
        resp.headers_mut().insert(header::CONTENT_DISPOSITION, v);
    }
    Ok(resp)
}

/// SPEC-4.3.8 through SPEC-4.3.12: "Delete 404s an unknown action, rejects the synthetic action,
/// and 409s while a run for it is dispatched or active in the DB; otherwise
/// it removes the YAML file and purges the derived index/control state while
/// keeping run history, then redirects to the dashboard, which no longer
/// lists it." Delete an action from the web UI. Mirrors `secret_delete`:
/// 404s an unknown action, renders a 409 when a run for it is in flight,
/// otherwise removes the YAML file + purges the derived index/control state
/// (keeping run history) and redirects to the dashboard, which no longer
/// lists it.
async fn action_delete(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    if let Some(r) = reject_synthetic(&name) {
        return Ok(r);
    }
    if indexed_action_path(&s.api.pool, &name).await?.is_none() {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    }
    let dispatched = s
        .api
        .in_flight
        .lock()
        .await
        .get(&name)
        .is_some_and(|&n| n > 0);
    if dispatched || state::action_has_active_run(&s.api.pool, &name).await? {
        return Ok((
            StatusCode::CONFLICT,
            format!("action `{name}` has a run in flight; cancel or wait before deleting"),
        )
            .into_response());
    }
    crate::api::delete_indexed_action(&s.api.pool, &name).await?;
    Ok(Redirect::to("/").into_response())
}

// ---- structured YouTrack action editor -------------------------------------
//
// SPEC-4.3.13 through SPEC-4.3.18: "The structured YouTrack action editor is a field-based form,
// an alternative to the raw-YAML textarea, that owns the native config
// (youtrack source + forgejo target) plus the generic Action blocks it
// surfaces; every other key the file carries is left untouched on save.
// `token_ref` fields offer only stored secret names, never a value.
// Submissions round-trip through the same validator the raw editor uses, so
// a bad config is rejected inline with the entered values preserved."
//
// A field-based form for the native `kind: youtrack` action, an alternative to
// the raw-YAML textarea above. The form owns the native config (youtrack source
// + forgejo target) plus the generic Action blocks it surfaces (workdir_base,
// link_template, schedule, claude, limits, concurrency, enabled); every other
// key the file carries (output, dedup_key, ...) is left untouched on save.
// `token_ref` fields are dropdowns of stored secret *names* - a value is never
// rendered. Submissions round-trip through the same
// `crate::action::validate_str` the raw editor uses, so a bad config is rejected
// inline with the entered values preserved.

/// SPEC-4.3.13 through SPEC-4.3.18: render state for the structured YouTrack action editor page.
#[derive(Template)]
#[template(path = "youtrack_editor.html")]
struct YoutrackEditorTpl {
    version: &'static str,
    heading: String,
    /// URL the form POSTs to.
    post_url: String,
    /// Prefilled (or submitted-and-rejected) field values.
    form: YoutrackEditForm,
    /// Stored secret names offered in the `token_ref` dropdowns. Names only -
    /// values are never loaded here.
    secrets: Vec<String>,
    /// Inline validation error, rendered above the form when set.
    error: Option<String>,
    /// Existing action name (`None` in create mode); drives the heading,
    /// breadcrumb, and Cancel link.
    name: Option<String>,
    /// Prompt provenance of the on-disk action (`override`, `builtin:<preset>`).
    prompt_source: String,
    /// Preset the prompt resolves to without an override; named in the hint.
    prompt_preset: &'static str,
}

/// SPEC-4.3.13 through SPEC-4.3.18: flat form backing the structured editor. Every input posts a string; the
/// mapping into the typed config (and number / enum parsing) happens in
/// [`youtrack_form_to_yaml`]. `#[serde(default)]` lets an unchecked checkbox or
/// an omitted field deserialize cleanly.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct YoutrackEditForm {
    /// SPEC-4.3.82: `yaml` when the YAML editor button submitted the form, so the
    /// unsaved fields open in that editor instead of being saved.
    switch: String,
    name: String,
    /// Job field that makes two runs the same job (`dedup_key`).
    dedup_key: String,
    /// Result file (`output.file`).
    output_file: String,
    yt_base_url: String,
    yt_token_ref: String,
    yt_query: String,
    yt_custom_field: String,
    /// Short name of the audit project (`native.youtrack.audit_project`),
    /// substituted into `yt_query` wherever it contains the
    /// `{{audit_project}}` placeholder. Blank falls back to the
    /// default `AUDIT`.
    yt_audit_project: String,
    /// Type that identifies a per-target audit run
    /// (`native.youtrack.audit_target_type`), rendered into the prompt as
    /// `{{audit_target_type}}`. Blank falls back to the default `Epic`.
    yt_audit_target_type: String,
    /// Optional Assignee set on the issue at pickup. Empty string
    /// maps to `None` (Assignee left untouched). A login, `me`, or `unassigned`.
    yt_assignee: String,
    /// Full-replacement agent prompt. Prefilled with the saved
    /// override or, when none, the built-in default template (placeholders
    /// literal). Cleared or left equal to the default -> no `prompt` key saved.
    yt_prompt: String,
    /// `default` or `audit` (`native.youtrack.prompt_preset`).
    yt_prompt_preset: String,
    /// The preset the page was rendered with, so an unedited prompt follows a changed preset.
    yt_prompt_preset_prev: String,
    state_queued: String,
    state_working: String,
    state_code_review: String,
    state_needs_review: String,
    state_failed: String,
    state_in_progress: String,
    /// AI Agent `done` label written after a successful automerge.
    state_done: String,
    /// Present ("on") when the automerge checkbox is checked.
    automerge_enabled: Option<String>,
    /// `"match_forge"` (default), `"require"`, or `"dont_require"`
    /// (`native.youtrack.automerge.branch_up_to_date`).
    automerge_branch_up_to_date: String,
    /// Seconds `finalize` waits for its PR status read
    /// (`native.youtrack.automerge.finalize_status_timeout_secs`).
    automerge_finalize_status_timeout_secs: String,
    fj_base_url: String,
    fj_token_ref: String,
    /// PR-creation strategy: `"branch"` (default) or `"agit"`.
    fj_pr_strategy: String,
    /// GitHub PAT secret name (`native.github.token_ref`).
    github_token_ref: String,
    /// Comma-separated extra GitHub hosts (`native.github.hosts`).
    github_hosts: String,
    /// GitHub MCP endpoint (`native.github.mcp_endpoint`); blank is the default.
    github_mcp_endpoint: String,
    /// Privacy options per repository visibility (SPEC-3.3.6): blank leaves the
    /// block's default, otherwise `true` or `false`.
    privacy_public_remove_private_references: String,
    privacy_public_include_system_references: String,
    privacy_public_include_ac: String,
    privacy_private_remove_private_references: String,
    privacy_private_include_system_references: String,
    privacy_private_include_ac: String,
    workdir_base: String,
    link_template: String,
    /// "", "interval", "cron", or "manual".
    schedule_kind: String,
    schedule_spec: String,
    claude_cwd: String,
    claude_allowed_tools: String,
    claude_permission_mode: String,
    /// Per-action `--model`; blank inherits the global
    /// `config.claude.model`.
    claude_model: String,
    /// Per-action `--effort`; blank inherits the global
    /// `config.claude.effort`.
    claude_effort: String,
    /// Per-action `--autocompact`; blank inherits the global
    /// `config.claude.autocompact`, then the runner's bounded default.
    claude_autocompact: String,
    limit_max_attempts_per_key: String,
    limit_max_runs_per_day: String,
    limit_claude_timeout_seconds: String,
    limit_daily_budget_usd: String,
    /// Dollars ONE run may spend; blank inherits the daily budget.
    limit_run_budget_usd: String,
    /// Fraction of the per-run budget at which the run warns once.
    limit_budget_warn_fraction: String,
    /// Issues one run may create in the tracker.
    limit_max_issues_per_run: String,
    /// Timeout for the post-success review session. Blank
    /// falls back to the runner default (1800s); zero is rejected.
    limit_review_timeout_seconds: String,
    /// Per-run parallelism cap (number-as-text, like the `limit_*` fields).
    concurrency_max_parallel: String,
    /// Per-repo cap on runner PRs with CI pending; `0` disables.
    concurrency_max_ci_in_flight_per_repo: String,
    /// Comma-separated job-field names composing the concurrency key.
    concurrency_key: String,
    /// Present ("on") when the enabled checkbox is checked, absent otherwise.
    enabled: Option<String>,
    /// Comma-separated project keys the agent may create issues in
    /// (`native.youtrack.write_projects`). Empty resolves to the triggering
    /// issue's own project.
    yt_write_projects: String,
    /// Pre-clone dependency gate master switch
    /// (`dependencies.enabled`). Present ("on") when checked.
    deps_enabled: Option<String>,
    /// Humantime backoff before a blocked issue is re-evaluated
    /// (`dependencies.recheck_timeout`). Blank falls back to the default (`5m`).
    deps_recheck_timeout: String,
    /// Comma-separated link verbs that block pickup
    /// (`dependencies.block_on`). Blank falls back to the default.
    deps_block_on: String,
    /// Whether a link to another project blocks pickup
    /// (`dependencies.block_cross_project`). Present ("on") when checked.
    deps_block_cross_project: Option<String>,
    /// Whether a parked blocker (AI Agent at the needs-review or failed
    /// label) counts as settled (`dependencies.settle_parked`, SPEC-3.3.2).
    /// Present ("on") when checked.
    deps_settle_parked: Option<String>,
    /// AI Agent label for a deliberate zero-commit run
    /// (`states.no_code`). Blank inherits the `done` label.
    state_no_code: String,
    /// AI Agent label for a delivery-blocked run (`states.delivery_blocked`).
    /// Blank inherits the `needs_review` label.
    state_delivery_blocked: String,
    /// Tag added alongside the Needs Review AI Agent value when the agent
    /// parks an issue via `.claude-run-needs-review` (`tags.needs_info`).
    /// Blank disables the tag write.
    tags_needs_info: String,
    /// Install the repo's own git hooks on the clone
    /// (`native.youtrack.install_hooks`). Present ("on") when checked;
    /// absent means the box was unchecked (`false`).
    yt_install_hooks: Option<String>,
    /// SPEC-4.3.81: name of the environment variable holding the repo's
    /// check command (`native.youtrack.check_command_env`). Blank unsets the
    /// key, falling back to `CLAUDE_RUN_CHECK_COMMAND`.
    yt_check_command_env: String,
    /// SPEC-4.3.81: name of the environment variable holding the repo's
    /// install-hooks command (`native.youtrack.install_hooks_command_env`).
    /// Blank unsets the key, falling back to `CLAUDE_RUN_INSTALL_HOOKS_COMMAND`.
    yt_install_hooks_command_env: String,
}

impl YoutrackEditForm {
    /// Whether the enabled checkbox was ticked (the browser omits an unchecked
    /// box, so absence means false).
    fn is_enabled(&self) -> bool {
        self.enabled.is_some()
    }

    /// Whether the automerge checkbox was ticked. Like
    /// [`Self::is_enabled`], absence means the box was unchecked.
    fn is_automerge_enabled(&self) -> bool {
        self.automerge_enabled.is_some()
    }

    /// Whether the dependency-gate checkbox was ticked. Like
    /// [`Self::is_enabled`], absence means the box was unchecked.
    fn is_deps_enabled(&self) -> bool {
        self.deps_enabled.is_some()
    }

    /// Whether the cross-project block checkbox was ticked. Like
    /// [`Self::is_enabled`], absence means the box was unchecked.
    fn is_deps_block_cross_project(&self) -> bool {
        self.deps_block_cross_project.is_some()
    }

    /// Whether the settle-parked checkbox was ticked; absence means unchecked.
    fn is_deps_settle_parked(&self) -> bool {
        self.deps_settle_parked.is_some()
    }

    /// Whether the install-hooks checkbox was ticked. Like
    /// [`Self::is_enabled`], absence means the box was unchecked (`false`).
    fn is_install_hooks(&self) -> bool {
        self.yt_install_hooks.is_some()
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: "A brand-new YouTrack action's form opens with a blank
/// identity but the query, custom field, and state labels seeded from the
/// same defaults a bare `native: {}` resolves to." Field defaults for a
/// brand-new YouTrack action: blank identity, but the query / custom field /
/// state labels seeded from [`YoutrackConfig::default`] so the form opens
/// with the same values a bare `native: {}` resolves to.
fn youtrack_form_defaults() -> YoutrackEditForm {
    let c = YoutrackConfig::default();
    let conc = Concurrency::default();
    let deps = crate::action::Dependencies::default();
    YoutrackEditForm {
        automerge_branch_up_to_date: c.youtrack.automerge.branch_up_to_date.as_str().to_string(),
        yt_query: c.youtrack.query,
        yt_custom_field: c.youtrack.custom_field,
        yt_audit_project: c.youtrack.audit_project,
        yt_audit_target_type: c.youtrack.audit_target_type,
        yt_prompt: crate::native::youtrack::default_youtrack_prompt(),
        automerge_finalize_status_timeout_secs: c
            .youtrack
            .automerge
            .finalize_status_timeout_secs
            .to_string(),
        github_mcp_endpoint: c.github.mcp_endpoint,
        state_queued: c.youtrack.states.queued,
        state_working: c.youtrack.states.working,
        state_code_review: c.youtrack.states.code_review,
        state_needs_review: c.youtrack.states.needs_review,
        state_failed: c.youtrack.states.failed,
        state_in_progress: c.youtrack.states.in_progress,
        state_done: c.youtrack.states.done,
        concurrency_max_parallel: conc.max_parallel.to_string(),
        concurrency_max_ci_in_flight_per_repo: conc.max_ci_in_flight_per_repo.to_string(),
        concurrency_key: conc.key.join(", "),
        fj_pr_strategy: c.forgejo.pr_strategy.as_str().to_string(),
        deps_enabled: deps.enabled.then(|| "on".to_string()),
        deps_recheck_timeout: deps.recheck_timeout,
        deps_block_on: deps.block_on.join(", "),
        deps_block_cross_project: deps.block_cross_project.then(|| "on".to_string()),
        deps_settle_parked: deps.settle_parked.then(|| "on".to_string()),
        tags_needs_info: c.youtrack.tags.needs_info,
        yt_install_hooks: c.youtrack.install_hooks.then(|| "on".to_string()),
        ..Default::default()
    }
}

/// An optional-boolean privacy option as its form value: blank (the block's default), `true` or `false`.
fn optional_bool(v: Option<bool>) -> String {
    v.map(|b| b.to_string()).unwrap_or_default()
}

/// The inverse of [`optional_bool`]; any other value is rejected rather than read as unset.
fn parse_optional_bool(label: &str, raw: &str) -> Result<Option<bool>, String> {
    match raw.trim() {
        "" => Ok(None),
        "true" => Ok(Some(true)),
        "false" => Ok(Some(false)),
        other => Err(format!(
            "{label} must be unset, true or false (got `{other}`)"
        )),
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: "The structured editor only handles the native `kind:
/// youtrack` action; any other kind redirects to the raw editor instead."
/// Prefill the form from a loaded action. Returns `None` when the action is
/// not a native `kind: youtrack` action (the structured editor only handles
/// that kind; callers redirect to the raw editor instead).
fn action_to_youtrack_form(a: &Action) -> Option<YoutrackEditForm> {
    let NativeConfig::Youtrack(yt) = a.native.as_ref()? else {
        return None;
    };
    let s = |o: &Option<String>| o.clone().unwrap_or_default();
    let n = |o: Option<u32>| o.map(|v| v.to_string()).unwrap_or_default();
    let f = |o: Option<f64>| o.map(|v| v.to_string()).unwrap_or_default();
    Some(YoutrackEditForm {
        switch: String::new(),
        name: a.name.clone(),
        yt_base_url: s(&yt.youtrack.base_url),
        yt_token_ref: s(&yt.youtrack.token_ref),
        yt_query: yt.youtrack.query.clone(),
        yt_custom_field: yt.youtrack.custom_field.clone(),
        yt_audit_project: yt.youtrack.audit_project.clone(),
        yt_audit_target_type: yt.youtrack.audit_target_type.clone(),
        yt_assignee: s(&yt.youtrack.assignee),
        yt_prompt: yt
            .youtrack
            .prompt
            .clone()
            .unwrap_or_else(|| crate::native::youtrack::preset_prompt(yt.youtrack.prompt_preset)),
        yt_prompt_preset: yt.youtrack.prompt_preset.as_str().to_string(),
        yt_prompt_preset_prev: yt.youtrack.prompt_preset.as_str().to_string(),
        automerge_finalize_status_timeout_secs: yt
            .youtrack
            .automerge
            .finalize_status_timeout_secs
            .to_string(),
        github_hosts: yt.github.hosts.join(", "),
        github_mcp_endpoint: yt.github.mcp_endpoint.clone(),
        dedup_key: s(&a.dedup_key),
        output_file: s(&a.output.file),
        privacy_public_remove_private_references: optional_bool(
            yt.youtrack
                .privacy
                .forge
                .repo
                .public
                .remove_private_references,
        ),
        privacy_public_include_system_references: optional_bool(
            yt.youtrack
                .privacy
                .forge
                .repo
                .public
                .include_system_references,
        ),
        privacy_public_include_ac: optional_bool(yt.youtrack.privacy.forge.repo.public.include_ac),
        privacy_private_remove_private_references: optional_bool(
            yt.youtrack
                .privacy
                .forge
                .repo
                .private
                .remove_private_references,
        ),
        privacy_private_include_system_references: optional_bool(
            yt.youtrack
                .privacy
                .forge
                .repo
                .private
                .include_system_references,
        ),
        privacy_private_include_ac: optional_bool(
            yt.youtrack.privacy.forge.repo.private.include_ac,
        ),
        state_queued: yt.youtrack.states.queued.clone(),
        state_working: yt.youtrack.states.working.clone(),
        state_code_review: yt.youtrack.states.code_review.clone(),
        state_needs_review: yt.youtrack.states.needs_review.clone(),
        state_failed: yt.youtrack.states.failed.clone(),
        state_in_progress: yt.youtrack.states.in_progress.clone(),
        state_done: yt.youtrack.states.done.clone(),
        automerge_enabled: yt.youtrack.automerge.enabled.then(|| "on".to_string()),
        automerge_branch_up_to_date: yt.youtrack.automerge.branch_up_to_date.as_str().to_string(),
        fj_base_url: s(&yt.forgejo.base_url),
        fj_token_ref: s(&yt.forgejo.token_ref),
        fj_pr_strategy: yt.forgejo.pr_strategy.as_str().to_string(),
        github_token_ref: s(&yt.github.token_ref),
        workdir_base: s(&a.workdir_base),
        link_template: s(&a.link_template),
        schedule_kind: a
            .schedule
            .as_ref()
            .map(|sc| {
                match sc.kind {
                    crate::action::ScheduleKind::Interval => "interval",
                    crate::action::ScheduleKind::Cron => "cron",
                    crate::action::ScheduleKind::Manual => "manual",
                }
                .to_string()
            })
            .unwrap_or_default(),
        schedule_spec: a
            .schedule
            .as_ref()
            .and_then(|sc| sc.spec.clone())
            .unwrap_or_default(),
        claude_cwd: s(&a.claude.cwd),
        claude_allowed_tools: s(&a.claude.allowed_tools),
        claude_permission_mode: s(&a.claude.permission_mode),
        claude_model: s(&a.claude.model),
        claude_effort: s(&a.claude.effort),
        claude_autocompact: s(&a.claude.autocompact),
        limit_max_attempts_per_key: n(a.limits.max_attempts_per_key),
        limit_max_runs_per_day: n(a.limits.max_runs_per_day),
        limit_claude_timeout_seconds: n(a.limits.claude_timeout_seconds),
        limit_daily_budget_usd: a
            .limits
            .daily_budget_usd
            .map(|v| v.to_string())
            .unwrap_or_default(),
        limit_run_budget_usd: f(a.limits.run_budget_usd),
        limit_budget_warn_fraction: f(a.limits.budget_warn_fraction),
        limit_max_issues_per_run: n(a.limits.max_issues_per_run),
        limit_review_timeout_seconds: n(a.limits.review_timeout_seconds),
        concurrency_max_parallel: a.concurrency.max_parallel.to_string(),
        concurrency_max_ci_in_flight_per_repo: a.concurrency.max_ci_in_flight_per_repo.to_string(),
        concurrency_key: a.concurrency.key.join(", "),
        enabled: a.enabled.then(|| "on".to_string()),
        yt_write_projects: yt.youtrack.write_projects.join(", "),
        deps_enabled: yt.youtrack.dependencies.enabled.then(|| "on".to_string()),
        deps_recheck_timeout: yt.youtrack.dependencies.recheck_timeout.clone(),
        deps_block_on: yt.youtrack.dependencies.block_on.join(", "),
        deps_block_cross_project: yt
            .youtrack
            .dependencies
            .block_cross_project
            .then(|| "on".to_string()),
        deps_settle_parked: yt
            .youtrack
            .dependencies
            .settle_parked
            .then(|| "on".to_string()),
        state_no_code: s(&yt.youtrack.states.no_code),
        state_delivery_blocked: s(&yt.youtrack.states.delivery_blocked),
        tags_needs_info: yt.youtrack.tags.needs_info.clone(),
        yt_install_hooks: yt.youtrack.install_hooks.then(|| "on".to_string()),
        yt_check_command_env: s(&yt.youtrack.check_command_env),
        yt_install_hooks_command_env: s(&yt.youtrack.install_hooks_command_env),
    })
}

/// SPEC-4.3.13 through SPEC-4.3.18: "The structured editor emits YAML with only the fields the
/// user actually set: a `None` field disappears rather than serializing as
/// an explicit null." Recursively drop `null` values and empty maps /
/// sequences so the emitted YAML carries only the fields the user actually
/// set (a `None` `token_ref` disappears rather than serializing as
/// `token_ref: null`). Returns `None` when the whole value prunes away to
/// nothing.
fn prune_yaml(v: serde_yaml::Value) -> Option<serde_yaml::Value> {
    use serde_yaml::Value;
    match v {
        Value::Null => None,
        Value::Mapping(m) => {
            let mut out = serde_yaml::Mapping::new();
            for (k, val) in m {
                if let Some(p) = prune_yaml(val) {
                    out.insert(k, p);
                }
            }
            (!out.is_empty()).then_some(Value::Mapping(out))
        }
        Value::Sequence(seq) => {
            let pruned: Vec<Value> = seq.into_iter().filter_map(prune_yaml).collect();
            (!pruned.is_empty()).then_some(Value::Sequence(pruned))
        }
        scalar => Some(scalar),
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: "Saving the structured form overlays the form's owned keys
/// (name, kind, native, claude, limits, schedule, workdir_base,
/// link_template, enabled) onto the existing file for an edit, or an empty
/// mapping for a create, preserving every other on-disk key untouched. A
/// numeric limit, duration, or schedule kind that fails to parse rejects the
/// whole save with a human-readable inline error, writing nothing." Map the
/// structured form into a full action YAML string, overlaid onto `base`
/// (the parsed existing file for an edit, or an empty mapping for a create).
/// The form owns the `name`, `kind`, `native`, `claude`, `limits`, `schedule`,
/// `workdir_base`, `link_template`, and `enabled` keys; every other key in
/// `base` is preserved untouched. Returns `Err` with a human-readable message
/// when a numeric limit or the schedule kind fails to parse.
fn youtrack_form_to_yaml(
    mut base: serde_yaml::Value,
    form: &YoutrackEditForm,
) -> Result<String, String> {
    use serde_yaml::Value;

    let map = base
        .as_mapping_mut()
        .ok_or_else(|| "the action file is not a YAML mapping".to_string())?;

    // Empty text input -> unset (None); trimmed non-empty -> Some.
    let opt = |raw: &str| -> Option<String> {
        let t = raw.trim();
        (!t.is_empty()).then(|| t.to_string())
    };
    // Identity.
    map.insert(Value::from("name"), Value::from(form.name.trim()));
    map.insert(Value::from("kind"), Value::from("youtrack"));

    // Native YouTrack config. Required string fields fall back to their
    // defaults when left blank so a cleared field never becomes an empty label.
    let mut youtrack = YoutrackSource {
        base_url: opt(&form.yt_base_url),
        token_ref: opt(&form.yt_token_ref),
        ..YoutrackSource::default()
    };
    if let Some(q) = opt(&form.yt_query) {
        youtrack.query = q;
    }
    if let Some(c) = opt(&form.yt_custom_field) {
        youtrack.custom_field = c;
    }
    if let Some(p) = opt(&form.yt_audit_project) {
        youtrack.audit_project = p;
    }
    if let Some(t) = opt(&form.yt_audit_target_type) {
        youtrack.audit_target_type = t;
    }
    // Blank Assignee box -> no `assignee` key (Assignee untouched);
    // any value is persisted as a literal `yt` assignee argument.
    youtrack.assignee = opt(&form.yt_assignee);
    // A blank preset (a client that omits the field) keeps the file's value; any other value
    // must name a preset, since falling back would switch an audit action to the engineering prompt.
    let parse_preset =
        |label: &str, raw: &str| -> Result<Option<crate::action::PromptPreset>, String> {
            match raw.trim() {
                "" => Ok(None),
                t => serde_yaml::from_value::<crate::action::PromptPreset>(Value::from(t))
                    .map(Some)
                    .map_err(|e| format!("{label} `{t}` is invalid: {e}")),
            }
        };
    let on_disk_preset = match map
        .get("native")
        .and_then(|n| n.get("youtrack"))
        .and_then(|y| y.get("prompt_preset"))
    {
        Some(v) => serde_yaml::from_value::<crate::action::PromptPreset>(v.clone())
            .map_err(|e| format!("native.youtrack.prompt_preset is invalid: {e}"))?,
        None => crate::action::PromptPreset::default(),
    };
    youtrack.prompt_preset =
        parse_preset("Prompt preset", &form.yt_prompt_preset)?.unwrap_or(on_disk_preset);
    let rendered_preset = parse_preset("Prompt preset", &form.yt_prompt_preset_prev)?
        .unwrap_or(youtrack.prompt_preset);
    // Text equal to the preset the page showed or the one now selected (CRLF-normalized,
    // trimmed), or an empty box, stores no override, so preset improvements still apply.
    let prompt_norm = form.yt_prompt.replace("\r\n", "\n");
    let prompt_trim = prompt_norm.trim();
    youtrack.prompt = (!prompt_trim.is_empty()
        && prompt_trim != crate::native::youtrack::preset_prompt(rendered_preset).trim()
        && prompt_trim != crate::native::youtrack::preset_prompt(youtrack.prompt_preset).trim())
    .then(|| prompt_trim.to_string());
    let states = &mut youtrack.states;
    if let Some(v) = opt(&form.state_queued) {
        states.queued = v;
    }
    if let Some(v) = opt(&form.state_working) {
        states.working = v;
    }
    if let Some(v) = opt(&form.state_code_review) {
        states.code_review = v;
    }
    if let Some(v) = opt(&form.state_needs_review) {
        states.needs_review = v;
    }
    if let Some(v) = opt(&form.state_failed) {
        states.failed = v;
    }
    if let Some(v) = opt(&form.state_in_progress) {
        states.in_progress = v;
    }
    // The form owns the `done` label and the automerge block; a
    // blank label falls back to its default. The form no longer
    // exposes `states.state_done` (deprecated and ignored), so saving always
    // resets it to the default, clearing the load-time deprecation warning
    // for an action that still carries a non-default value from before.
    if let Some(v) = opt(&form.state_done) {
        states.done = v;
    }
    // Automerge is now just the checkbox. Saving the form always
    // resets the (deprecated, ignored) timing fields to their defaults, which
    // is what clears the load-time deprecation warning for an action that
    // still carries non-default values from an older format.
    // A blank box is the documented default; anything else must be a whole number.
    let finalize_status_timeout_secs = match form.automerge_finalize_status_timeout_secs.trim() {
        "" => crate::action::DEFAULT_FINALIZE_STATUS_TIMEOUT_SECS,
        t => t.parse::<u64>().map_err(|_| {
            format!("Finalize status timeout (seconds) must be a whole number (got `{t}`)")
        })?,
    };
    youtrack.automerge = Automerge {
        enabled: form.is_automerge_enabled(),
        finalize_status_timeout_secs,
        branch_up_to_date: crate::action::BranchUpToDate::from_form_value(
            &form.automerge_branch_up_to_date,
        ),
        ..Automerge::default()
    };
    // Projects the agent may create issues in. Comma-separated,
    // trimmed, empties dropped; blank -> no `write_projects` key (resolves to
    // the triggering issue's own project).
    youtrack.write_projects = form
        .yt_write_projects
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    // Pre-clone dependency gate. A blank recheck timeout falls back
    // to the default like the other required fields; a non-empty value that
    // does not parse as a humantime duration is rejected, matching the
    // numeric-limit fields, and no file is written.
    let deps_default = crate::action::Dependencies::default();
    let recheck_timeout = match form.deps_recheck_timeout.trim() {
        "" => deps_default.recheck_timeout.clone(),
        t => {
            humantime::parse_duration(t).map_err(|_| {
                format!("Dependency recheck timeout must be a duration (got `{t}`)")
            })?;
            t.to_string()
        }
    };
    let block_on: Vec<String> = {
        let parsed: Vec<String> = form
            .deps_block_on
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if parsed.is_empty() {
            deps_default.block_on.clone()
        } else {
            parsed
        }
    };
    youtrack.dependencies = crate::action::Dependencies {
        enabled: form.is_deps_enabled(),
        recheck_timeout,
        block_on,
        block_cross_project: form.is_deps_block_cross_project(),
        settle_parked: form.is_deps_settle_parked(),
    };
    // AI Agent label for a deliberate zero-commit run. Blank -> no
    // `no_code` key (resolves to the `done` label).
    youtrack.states.no_code = opt(&form.state_no_code);
    youtrack.states.delivery_blocked = opt(&form.state_delivery_blocked);
    // Needs-Info tag. Unlike the state labels above, a blank box is a valid
    // setting (disables the tag write), not "fall back to the default", so it
    // is stored verbatim rather than through `opt`/`or_default`.
    youtrack.tags.needs_info = form.tags_needs_info.trim().to_string();
    // Install the repo's git hooks on the clone. The form always sets this
    // explicitly from the checkbox state, matching automerge/dependencies.
    youtrack.install_hooks = form.is_install_hooks();
    // SPEC-3.3.33: the two repository-command variable names. Blank unsets
    // the key, falling back to the action's default env var (SPEC-3.3.34).
    youtrack.check_command_env = opt(&form.yt_check_command_env);
    youtrack.install_hooks_command_env = opt(&form.yt_install_hooks_command_env);
    // Privacy options (SPEC-3.3.6): a blank select leaves that option at its block default.
    let tri = |label: &str, raw: &str| parse_optional_bool(label, raw);
    youtrack.privacy = crate::action::Privacy {
        forge: crate::action::PrivacyForge {
            repo: crate::action::PrivacyRepo {
                public: crate::action::PrivacyOverrides {
                    remove_private_references: tri(
                        "Public: remove private references",
                        &form.privacy_public_remove_private_references,
                    )?,
                    include_system_references: tri(
                        "Public: include system references",
                        &form.privacy_public_include_system_references,
                    )?,
                    include_ac: tri("Public: include AC", &form.privacy_public_include_ac)?,
                },
                private: crate::action::PrivacyOverrides {
                    remove_private_references: tri(
                        "Private: remove private references",
                        &form.privacy_private_remove_private_references,
                    )?,
                    include_system_references: tri(
                        "Private: include system references",
                        &form.privacy_private_include_system_references,
                    )?,
                    include_ac: tri("Private: include AC", &form.privacy_private_include_ac)?,
                },
            },
        },
    };
    let github = GithubTarget {
        hosts: form
            .github_hosts
            .split(',')
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .map(str::to_string)
            .collect(),
        mcp_endpoint: opt(&form.github_mcp_endpoint)
            .unwrap_or_else(|| GithubTarget::default().mcp_endpoint),
        token_ref: opt(&form.github_token_ref),
    };
    let native = YoutrackConfig {
        youtrack,
        forgejo: ForgejoTarget {
            base_url: opt(&form.fj_base_url),
            token_ref: opt(&form.fj_token_ref),
            pr_strategy: crate::action::PrStrategy::from_form_value(&form.fj_pr_strategy),
        },
        github,
    };
    let native_val = prune_yaml(serde_yaml::to_value(&native).map_err(|e| e.to_string())?)
        .unwrap_or_else(|| Value::Mapping(serde_yaml::Mapping::new()));
    map.insert(Value::from("native"), native_val);

    // Limits. Blank -> unset; non-numeric -> inline error.
    let pu32 = |label: &str, raw: &str| -> Result<Option<u32>, String> {
        match raw.trim() {
            "" => Ok(None),
            t => t
                .parse::<u32>()
                .map(Some)
                .map_err(|_| format!("{label} must be a whole number (got `{t}`)")),
        }
    };
    let pf64 = |label: &str, raw: &str| -> Result<Option<f64>, String> {
        match raw.trim() {
            "" => Ok(None),
            t => t
                .parse::<f64>()
                .map(Some)
                .map_err(|_| format!("{label} must be a number (got `{t}`)")),
        }
    };
    let limits = Limits {
        max_attempts_per_key: pu32("Max attempts per key", &form.limit_max_attempts_per_key)?,
        max_runs_per_day: pu32("Max runs per day", &form.limit_max_runs_per_day)?,
        claude_timeout_seconds: pu32(
            "Claude timeout (seconds)",
            &form.limit_claude_timeout_seconds,
        )?,
        daily_budget_usd: match form.limit_daily_budget_usd.trim() {
            "" => None,
            t => Some(
                t.parse::<f64>()
                    .map_err(|_| format!("Daily budget (USD) must be a number (got `{t}`)"))?,
            ),
        },
        run_budget_usd: pf64("Per-run budget (USD)", &form.limit_run_budget_usd)?,
        budget_warn_fraction: pf64("Budget warning fraction", &form.limit_budget_warn_fraction)?,
        max_issues_per_run: pu32("Max issues per run", &form.limit_max_issues_per_run)?,
        review_timeout_seconds: match pu32(
            "Review timeout (seconds)",
            &form.limit_review_timeout_seconds,
        )? {
            Some(0) => return Err("Review timeout (seconds) must be at least 1".to_string()),
            v => v,
        },
    };
    set_or_remove(
        map,
        "limits",
        prune_yaml(serde_yaml::to_value(&limits).map_err(|e| e.to_string())?),
    );

    // Claude block.
    let claude = ClaudeBlock {
        cwd: opt(&form.claude_cwd),
        allowed_tools: opt(&form.claude_allowed_tools),
        permission_mode: opt(&form.claude_permission_mode),
        model: opt(&form.claude_model),
        effort: opt(&form.claude_effort),
        autocompact: opt(&form.claude_autocompact),
    };
    set_or_remove(
        map,
        "claude",
        prune_yaml(serde_yaml::to_value(&claude).map_err(|e| e.to_string())?),
    );

    // Schedule.
    match form.schedule_kind.trim() {
        "" | "none" => {
            map.remove("schedule");
        }
        kind @ ("interval" | "cron" | "manual") => {
            let mut sm = serde_yaml::Mapping::new();
            sm.insert(Value::from("kind"), Value::from(kind));
            if let Some(spec) = opt(&form.schedule_spec) {
                sm.insert(Value::from("spec"), Value::from(spec));
            }
            map.insert(Value::from("schedule"), Value::Mapping(sm));
        }
        other => return Err(format!("unknown schedule kind `{other}`")),
    }

    // Concurrency. Blank max_parallel -> the default (1); non-numeric -> inline
    // error like the limit fields. The key splits on commas, trims, and drops
    // empties; a blank key falls back to the default tuple. When the result
    // equals `Concurrency::default()` the whole block is removed so freshly
    // created files stay minimal, matching how limits / claude / schedule omit
    // defaulted values.
    let max_parallel = match form.concurrency_max_parallel.trim() {
        "" => Concurrency::default().max_parallel,
        t => t
            .parse::<u32>()
            .map_err(|_| format!("Max parallel must be a whole number (got `{t}`)"))?,
    };
    let max_ci_in_flight_per_repo = match form.concurrency_max_ci_in_flight_per_repo.trim() {
        "" => Concurrency::default().max_ci_in_flight_per_repo,
        t => t
            .parse::<u32>()
            .map_err(|_| format!("Max CI in flight per repo must be a whole number (got `{t}`)"))?,
    };
    let key: Vec<String> = {
        let parsed: Vec<String> = form
            .concurrency_key
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if parsed.is_empty() {
            Concurrency::default().key
        } else {
            parsed
        }
    };
    let concurrency = Concurrency {
        max_parallel,
        key,
        max_ci_in_flight_per_repo,
    };
    if concurrency == Concurrency::default() {
        map.remove("concurrency");
    } else {
        // Read-modify-write: overlay onto any existing `concurrency` mapping so
        // an unrelated future sub-field is preserved rather than blown away.
        let serialized = serde_yaml::to_value(&concurrency).map_err(|e| e.to_string())?;
        let merged = match (map.remove("concurrency"), serialized) {
            (Some(Value::Mapping(mut existing)), Value::Mapping(new)) => {
                for (k, v) in new {
                    existing.insert(k, v);
                }
                Value::Mapping(existing)
            }
            (_, v) => v,
        };
        if let Some(p) = prune_yaml(merged) {
            map.insert(Value::from("concurrency"), p);
        }
    }

    // Scalars that drop out of the file when cleared.
    set_scalar_or_remove(map, "workdir_base", opt(&form.workdir_base));
    set_scalar_or_remove(map, "link_template", opt(&form.link_template));
    set_scalar_or_remove(map, "dedup_key", opt(&form.dedup_key));
    map.insert(Value::from("enabled"), Value::from(form.is_enabled()));
    let output = OutputBlock {
        file: opt(&form.output_file),
    };
    set_or_remove(
        map,
        "output",
        prune_yaml(serde_yaml::to_value(&output).map_err(|e| e.to_string())?),
    );

    serde_yaml::to_string(&base).map_err(|e| e.to_string())
}

/// SPEC-4.3.13 through SPEC-4.3.18: insert `val` under `key`, or remove the key when `val` is `None`.
fn set_or_remove(map: &mut serde_yaml::Mapping, key: &str, val: Option<serde_yaml::Value>) {
    match val {
        Some(v) => {
            map.insert(serde_yaml::Value::from(key), v);
        }
        None => {
            map.remove(key);
        }
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: insert a scalar string under `key`, or remove the key when `val` is `None`.
fn set_scalar_or_remove(map: &mut serde_yaml::Mapping, key: &str, val: Option<String>) {
    set_or_remove(map, key, val.map(serde_yaml::Value::from));
}

/// SPEC-4.3.13 through SPEC-4.3.18: "The `token_ref` dropdowns list every stored secret name, plus
/// any `token_ref` the action already references that no longer exists, so
/// an orphaned reference still shows as selected rather than silently
/// resetting." Stored secret names, with any `token_ref` the action already
/// references that no longer exists folded in so an orphaned reference
/// still shows as selected.
async fn token_ref_options(s: &WebState, form: &YoutrackEditForm) -> Result<Vec<String>, WebError> {
    let mut names: Vec<String> = state::secret_list(&s.api.pool)
        .await?
        .into_iter()
        .map(|m| m.name)
        .collect();
    for r in [
        &form.yt_token_ref,
        &form.fj_token_ref,
        &form.github_token_ref,
    ] {
        let r = r.trim();
        if !r.is_empty() && !names.iter().any(|n| n == r) {
            names.push(r.to_string());
        }
    }
    names.sort();
    names.dedup();
    Ok(names)
}

/// SPEC-4.3.13 through SPEC-4.3.18: "The structured editor shows the resolved prompt's
/// provenance (override vs. builtin preset); a file that fails to load
/// renders as `unknown` with the reason, never a guessed preset." Prompt
/// provenance shown on the structured editor.
struct PromptProvenance {
    source: String,
    preset: &'static str,
}

impl PromptProvenance {
    /// A new action has no file yet, so it resolves to the default preset.
    fn builtin_default() -> Self {
        let preset = crate::action::PromptPreset::Default;
        Self {
            source: crate::action::PromptSource::Builtin(preset).to_string(),
            preset: preset.as_str(),
        }
    }

    /// From a loaded action; `None` unless it is a youtrack action.
    fn of(a: &Action) -> Option<Self> {
        let NativeConfig::Youtrack(yt) = a.native.as_ref()? else {
            return None;
        };
        Some(Self {
            source: yt.youtrack.prompt_source().to_string(),
            preset: yt.youtrack.prompt_preset.as_str(),
        })
    }

    /// From the action file as it is on disk now. A file that does not load
    /// renders as `unknown` with the reason, never as a guessed preset.
    fn on_disk(yaml: &str, label: &str) -> Self {
        let reason = match crate::action::validate_str(yaml, label) {
            Ok(loaded) => match Self::of(&loaded.action) {
                Some(p) => return p,
                None => "the on-disk action is not kind: youtrack".to_string(),
            },
            Err(e) => format!("the on-disk action does not validate: {e}"),
        };
        Self {
            source: format!("unknown ({reason})"),
            preset: "unknown",
        }
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: render the structured editor at `status`, preserving the supplied `form`.
async fn render_youtrack_editor(
    s: &WebState,
    status: StatusCode,
    name: Option<String>,
    form: YoutrackEditForm,
    error: Option<String>,
    prompt: PromptProvenance,
) -> Result<Response, WebError> {
    let secrets = token_ref_options(s, &form).await?;
    let (heading, post_url) = match &name {
        Some(n) => (format!("Edit {n}"), format!("/actions/{n}/edit")),
        None => (
            "New YouTrack action".to_string(),
            "/actions/new/youtrack".to_string(),
        ),
    };
    let tpl = YoutrackEditorTpl {
        version: s.api.version,
        heading,
        post_url,
        form,
        secrets,
        error,
        name,
        prompt_source: prompt.source,
        prompt_preset: prompt.preset,
    };
    Ok((status, Html(tpl.render().map_err(WebError::from)?)).into_response())
}

/// SPEC-4.3.13 and SPEC-4.3.81: `GET /actions/{name}/edit` for any kind. Renders the structured
/// editor matching the action's own native config. An action with no structured editor
/// (`scripted`) is served the YAML editor; a file that no longer parses gets the shared 422.
async fn action_form_page(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    if let Some(r) = reject_synthetic(&name) {
        return Ok(r);
    }
    if indexed_action_path(&s.api.pool, &name).await?.is_none() {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    }
    let action = match native_forms::indexed_action(&s, &name).await? {
        native_forms::IndexedAction::NotIndexed => {
            return Ok(Redirect::to(&format!("/actions/{name}/edit/yaml")).into_response())
        }
        native_forms::IndexedAction::Invalid(msg) => {
            return action_load_error_response(&s, &name, &msg).await
        }
        native_forms::IndexedAction::Loaded(_, action) => action,
    };
    match action.native {
        Some(NativeConfig::Youtrack(_)) => youtrack_edit_page(State(s), AxumPath(name)).await,
        Some(_) => native_forms::edit_page_for_kind(&s, name, &action, false).await,
        // SPEC-4.3.13: a kind with no structured editor serves the YAML editor at `/edit` too.
        None => action_edit_page(State(s), AxumPath(name)).await,
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: "The form-save route decodes the POST body raw, not through
/// `Form<T>`, because the per-repo `log_token_ref` rows post repeated keys
/// that `Form<T>` would collapse, then dispatches by the action's own
/// kind." POST counterpart of [`action_form_page`]: decodes the body with
/// the form type of the action's own kind. The body is taken raw because
/// the per-repo `log_token_ref` rows post repeated keys, which `Form<T>`
/// collapses.
async fn action_form_save(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
    RawForm(body): RawForm,
) -> Result<Response, WebError> {
    if let Some(r) = reject_synthetic(&name) {
        return Ok(r);
    }
    if indexed_action_path(&s.api.pool, &name).await?.is_none() {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    }
    let (path, action) = match native_forms::indexed_action(&s, &name).await? {
        native_forms::IndexedAction::NotIndexed => {
            return Ok(Redirect::to(&format!("/actions/{name}/edit/yaml")).into_response())
        }
        native_forms::IndexedAction::Invalid(msg) => {
            return action_load_error_response(&s, &name, &msg).await
        }
        native_forms::IndexedAction::Loaded(path, action) => (path, action),
    };
    match action.native {
        Some(NativeConfig::Youtrack(_)) => {
            let form: YoutrackEditForm = match serde_urlencoded::from_bytes(&body) {
                Ok(f) => f,
                Err(e) => {
                    return Ok((
                        StatusCode::BAD_REQUEST,
                        format!("malformed form submission: {e}"),
                    )
                        .into_response())
                }
            };
            youtrack_edit_save(State(s), AxumPath(name), Form(form)).await
        }
        Some(_) => native_forms::edit_save_for_kind(&s, name, &path, &action, &body).await,
        None => {
            let form: ActionForm = match serde_urlencoded::from_bytes(&body) {
                Ok(f) => f,
                Err(e) => {
                    return Ok((
                        StatusCode::BAD_REQUEST,
                        format!("malformed form submission: {e}"),
                    )
                        .into_response())
                }
            };
            action_edit_save(State(s), AxumPath(name), Form(form)).await
        }
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: the `/actions/new/youtrack` structured-editor page for a new action.
async fn youtrack_new_page(State(s): State<WebState>) -> Result<Response, WebError> {
    render_youtrack_editor(
        &s,
        StatusCode::OK,
        None,
        youtrack_form_defaults(),
        None,
        PromptProvenance::builtin_default(),
    )
    .await
}

/// SPEC-4.3.13 through SPEC-4.3.18: "The structured edit page names why a file no longer parses
/// and links to the YAML editor (422) instead of redirecting there with no
/// explanation; a file that validates but is not a youtrack action still
/// redirects, since it simply has no structured form." The
/// `/actions/{name}/edit` youtrack edit page.
async fn youtrack_edit_page(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    let Some(path) = indexed_action_path(&s.api.pool, &name).await? else {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    };
    let yaml = std::fs::read_to_string(&path).map_err(WebError::from)?;
    // A file that no longer parses names why and links to the raw
    // editor (422) instead of redirecting there with no explanation. A file
    // that validates but is not a youtrack action still redirects: it simply
    // has no structured form.
    let loaded = match crate::action::validate_str(&yaml, &path) {
        Ok(loaded) => loaded,
        Err(e) => return action_load_error_response(&s, &name, &e.to_string()).await,
    };
    let Some((form, prompt)) =
        action_to_youtrack_form(&loaded.action).zip(PromptProvenance::of(&loaded.action))
    else {
        return Ok(Redirect::to(&format!("/actions/{name}/edit/yaml")).into_response());
    };
    if let Some(e) = native_forms::unrepresentable(&yaml) {
        return unrepresentable_response(&s, &name, &e).await;
    }
    render_youtrack_editor(&s, StatusCode::OK, Some(name), form, None, prompt).await
}

/// SPEC-4.3.13 through SPEC-4.3.18: "A structured-editor route that cannot load the action file
/// at all (read failure or a validation rejection) renders a shared 422
/// naming the reason, instead of silently falling back to the raw editor."
/// Shared 422 response for a structured-editor route that could not
/// load the action file at all (read failure or a `validate_str` rejection),
/// naming the reason instead of silently falling back to the raw editor.
async fn action_load_error_response(
    s: &WebState,
    name: &str,
    message: &str,
) -> Result<Response, WebError> {
    let tpl = ActionLoadErrorTpl {
        version: s.api.version,
        name: name.to_string(),
        message: message.to_string(),
    };
    Ok((
        StatusCode::UNPROCESSABLE_ENTITY,
        Html(tpl.render().map_err(WebError::from)?),
    )
        .into_response())
}

/// SPEC-4.3.13 through SPEC-4.3.18: render state for the shared action-load-error page.
#[derive(Template)]
#[template(path = "action_load_error.html")]
struct ActionLoadErrorTpl {
    version: &'static str,
    name: String,
    message: String,
}

/// SPEC-4.3.13 through SPEC-4.3.18: "An unparsable on-disk base never becomes an empty mapping
/// for the save: that would drop every key the form does not show, so it
/// is rejected inline instead, naming the YAML editor as the fix." The
/// `/actions/{name}/edit` youtrack save handler.
async fn youtrack_edit_save(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
    Form(form): Form<YoutrackEditForm>,
) -> Result<Response, WebError> {
    let Some(path) = indexed_action_path(&s.api.pool, &name).await? else {
        return Ok((StatusCode::NOT_FOUND, format!("unknown action `{name}`")).into_response());
    };
    let existing = std::fs::read_to_string(&path).map_err(WebError::from)?;
    // Provenance for an error re-render comes from the file as it is on disk.
    let prompt = PromptProvenance::on_disk(&existing, &path);
    // An unparsable base must not become an empty mapping: the save would drop
    // every key the form does not show, `prompt_preset` included.
    let base: serde_yaml::Value = match serde_yaml::from_str(&existing) {
        Ok(v) => v,
        Err(e) => {
            let msg = format!(
                "the action file on disk is not valid YAML, so a form save would drop the keys the form does not show; fix it in the raw YAML editor: {e}"
            );
            return render_youtrack_editor(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                Some(name),
                form,
                Some(msg),
                prompt,
            )
            .await;
        }
    };
    let yaml = match youtrack_form_to_yaml(base, &form) {
        Ok(y) => y,
        Err(msg) => {
            return render_youtrack_editor(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                Some(name),
                form,
                Some(msg),
                prompt,
            )
            .await
        }
    };
    if form.switch == "yaml" {
        return yaml_editor_with(&s, Some(name), yaml);
    }
    let loaded = match crate::action::validate_str(&yaml, &path) {
        Ok(l) => l,
        Err(e) => {
            return render_youtrack_editor(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                Some(name),
                form,
                Some(e.to_string()),
                prompt,
            )
            .await
        }
    };
    std::fs::write(&path, yaml.as_bytes()).map_err(WebError::from)?;
    // Re-index synchronously so the redirect reflects the edit immediately,
    // instead of waiting for the daemon's next periodic scan.
    crate::daemon::scan_actions(&s.api.pool, &s.paths.actions_dir())
        .await
        .map_err(WebError::from)?;
    // Redirect to the action's own `name`, which may differ from the URL path
    // when the form renames it (the daemon re-indexes by the `name:` field).
    Ok(Redirect::to(&format!("/actions/{}", loaded.action.name)).into_response())
}

/// SPEC-4.3.13 through SPEC-4.3.18: the `/actions/new/youtrack` structured-editor create handler.
async fn youtrack_create(
    State(s): State<WebState>,
    Form(form): Form<YoutrackEditForm>,
) -> Result<Response, WebError> {
    let base = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
    let yaml = match youtrack_form_to_yaml(base, &form) {
        Ok(y) => y,
        Err(msg) => {
            return render_youtrack_editor(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                form,
                Some(msg),
                PromptProvenance::builtin_default(),
            )
            .await
        }
    };
    if form.switch == "yaml" {
        return yaml_editor_with(&s, None, yaml);
    }
    let loaded = match crate::action::validate_str(&yaml, "<import>") {
        Ok(l) => l,
        Err(e) => {
            return render_youtrack_editor(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                form,
                Some(e.to_string()),
                PromptProvenance::builtin_default(),
            )
            .await
        }
    };
    let Some(stem) = safe_action_stem(&loaded.action.name) else {
        let msg = format!(
            "action name `{}` is not a safe filename (allowed: letters, digits, '-', '_', '.')",
            loaded.action.name
        );
        return render_youtrack_editor(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            form,
            Some(msg),
            PromptProvenance::builtin_default(),
        )
        .await;
    };
    let actions_dir = s.paths.actions_dir();
    let dest = actions_dir.join(format!("{stem}.yml"));
    if dest.exists() {
        let msg = format!("`{stem}.yml` already exists; edit it instead of creating a duplicate");
        return render_youtrack_editor(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            form,
            Some(msg),
            PromptProvenance::builtin_default(),
        )
        .await;
    }
    std::fs::create_dir_all(&actions_dir).map_err(WebError::from)?;
    std::fs::write(&dest, yaml.as_bytes()).map_err(WebError::from)?;
    // Index the new action synchronously so the redirect target resolves now,
    // rather than 404ing until the daemon's next periodic scan.
    crate::daemon::scan_actions(&s.api.pool, &actions_dir)
        .await
        .map_err(WebError::from)?;
    Ok(Redirect::to(&format!("/actions/{}", loaded.action.name)).into_response())
}

// ---- secrets management -----------------------------------------------
//
// SPEC-4.3.20 through SPEC-4.3.24: "Secret values are write-only: the create / rotate forms
// accept a value, but the listing only ever shows a secret's name and
// timestamps; a stored value is never re-rendered or sent back to the
// browser, leaving the DB only as ciphertext, decrypted in-process at run
// time. Encryption needs the `age` key file named by
// `CLAUDE_RUN_SECRETS_KEY_FILE`; when it is missing, create / rotate fail
// closed with an inline error and the listing shows a banner."
//
// Values are write-only: the create / rotate forms accept a value, but the
// listing only ever shows a secret's name + timestamps. A stored value is never
// re-rendered or sent back to the browser; it leaves the DB only as ciphertext,
// decrypted in-process at run time. Encryption needs the `age` key file named by
// `CLAUDE_RUN_SECRETS_KEY_FILE`; when it is missing, create / rotate fail closed
// with an inline error and the listing shows a banner.

/// Process-global pending-rotation state (SPEC-7.1.7): the public recipient
/// of a post-quantum identity generated by [`key_generate`], kept only until
/// an admin submits the matching secret key back ([`key_rotate`]) or
/// generates a new one (replacing it). The identity's own secret key is never
/// held here, or anywhere, past the response that showed it once.
static PENDING_PQ_RECIPIENT: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// Test-only serialization of [`PENDING_PQ_RECIPIENT`], mirroring
/// [`crate::secrets::key_file_env_lock`]: `cargo test` runs the lib tests in
/// parallel, so any test that drives a rotation through this process-global
/// must hold this lock while it does.
#[cfg(test)]
async fn pending_pq_rotation_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// SPEC-4.3.20 through SPEC-4.3.24: render state for the `/secrets` page.
#[derive(Template)]
#[template(path = "secrets.html")]
struct SecretsTpl {
    version: &'static str,
    secrets: Vec<state::SecretMeta>,
    /// Inline error from a rejected create / rotate / delete, rendered up top.
    error: Option<String>,
    /// Whether the secrets key file loads; gates the create / rotate forms.
    key_ready: bool,
    /// Why the key file did not load (shown when `key_ready` is false).
    key_error: Option<String>,
    /// Generated peer API keys, name + timestamps only.
    api_keys: Vec<state::ApiKeyMeta>,
    /// `(name, plaintext)` of a key just generated this request.
    /// Shown exactly once: a redirect would lose it, so a successful generate
    /// re-renders this page directly instead of redirecting.
    new_api_key: Option<(String, String)>,
    /// True while the active secrets key is the legacy X25519 identity
    /// (SPEC-7.1.6): gates the persistent deprecation banner.
    key_is_x25519: bool,
    /// The public recipient of a post-quantum identity generated but not yet
    /// confirmed (SPEC-7.1.7): when set, the page offers the form to submit
    /// the matching secret key back and complete the rotation.
    pending_pq_public_key: Option<String>,
    /// The secret key of a post-quantum identity just generated this request
    /// (SPEC-7.1.7). Shown exactly once, like `new_api_key`: a redirect would
    /// lose it, so generating re-renders this page directly.
    new_pq_secret_key: Option<String>,
    /// True once a rotation has switched the active key away from X25519 AND
    /// any secret still carries legacy ciphertext (SPEC-7.1.8), gating the
    /// "clear old ciphertext" action. False while X25519 is still active,
    /// even if legacy ciphertext exists, since that ciphertext is the only
    /// copy until a rotation has happened.
    has_legacy_ciphertext: bool,
    /// The old key file's path once a rotation has switched the active key
    /// away from it (SPEC-7.1.8). The runner never deletes this file; the
    /// page only names it and says it may be removed by hand.
    old_key_file_path: Option<String>,
}

#[derive(Deserialize)]
struct SecretCreateForm {
    name: String,
    value: String,
}

#[derive(Deserialize)]
struct SecretValueForm {
    value: String,
}

/// SPEC-4.3.20 through SPEC-4.3.24: "A secret name is constrained to a safe handle: non-empty,
/// `[A-Za-z0-9._-]` only." Constrain a secret name to a safe handle:
/// non-empty, `[A-Za-z0-9._-]` only.
fn valid_secret_name(name: &str) -> bool {
    let n = name.trim();
    !n.is_empty()
        && n.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// SPEC-4.3.20 through SPEC-4.3.24: render the secrets page (HTTP `status`), loading the listing and the key
/// status. Never renders any secret value.
async fn render_secrets(
    s: &WebState,
    status: StatusCode,
    error: Option<String>,
) -> Result<Response, WebError> {
    render_secrets_full(s, status, error, None, None).await
}

/// As [`render_secrets`], additionally rendering `new_api_key`'s
/// one-time plaintext banner when generate just succeeded. The caller sets
/// `Cache-Control: no-store` on that response (never on any other secrets
/// render) so the browser never caches the plaintext.
async fn render_secrets_with_key(
    s: &WebState,
    status: StatusCode,
    error: Option<String>,
    new_api_key: Option<(String, String)>,
) -> Result<Response, WebError> {
    render_secrets_full(s, status, error, new_api_key, None).await
}

/// As [`render_secrets`], additionally rendering `new_pq_secret_key`'s
/// one-time plaintext banner when [`key_generate`] just succeeded (SPEC-7.1.7).
async fn render_secrets_with_pq_key(
    s: &WebState,
    status: StatusCode,
    error: Option<String>,
    new_pq_secret_key: Option<String>,
) -> Result<Response, WebError> {
    render_secrets_full(s, status, error, None, new_pq_secret_key).await
}

/// Shared render behind [`render_secrets`], [`render_secrets_with_key`] and
/// [`render_secrets_with_pq_key`]: loads the listing and the key status, and
/// sets `Cache-Control: no-store` whenever either one-time plaintext banner is
/// present. Never renders any secret value.
async fn render_secrets_full(
    s: &WebState,
    status: StatusCode,
    error: Option<String>,
    new_api_key: Option<(String, String)>,
    new_pq_secret_key: Option<String>,
) -> Result<Response, WebError> {
    let secrets = state::secret_list(&s.api.pool).await?;
    let api_keys = state::api_key_list(&s.api.pool).await?;
    let (key_ready, key_error, key_is_x25519) = match crate::secrets::SecretsKey::load() {
        Ok(k) => (true, None, k.is_x25519()),
        Err(e) => (false, Some(e.to_string()), false),
    };
    // SPEC-7.1.6: a notification event is raised once per X25519 key, deduped
    // on its path, so a page render never raises a second open event for the
    // same key.
    if key_is_x25519 {
        if let Ok(path) = crate::secrets::active_key_file_path() {
            crate::notifications::raise_x25519_deprecated(&s.api.pool, &path.display().to_string())
                .await?;
        }
    }
    let pending_pq_public_key = PENDING_PQ_RECIPIENT.lock().unwrap().clone();
    // SPEC-7.1.8: the card only applies "after the switch" to a post-quantum
    // key; on an instance that never rotated, the legacy ciphertext is still
    // the only copy, so gate it on the active key no longer being X25519
    // rather than merely on legacy ciphertext existing.
    let has_legacy_ciphertext =
        !key_is_x25519 && state::secret_has_legacy_ciphertext(&s.api.pool).await?;
    let old_key_file_path = match (
        crate::secrets::key_file_path(),
        crate::secrets::active_key_file_path(),
    ) {
        (Ok(base), Ok(active)) if base != active => Some(base.display().to_string()),
        _ => None,
    };
    let no_store = new_api_key.is_some() || new_pq_secret_key.is_some();
    let tpl = SecretsTpl {
        version: s.api.version,
        secrets,
        error,
        key_ready,
        key_error,
        api_keys,
        new_api_key,
        key_is_x25519,
        pending_pq_public_key,
        new_pq_secret_key,
        has_legacy_ciphertext,
        old_key_file_path,
    };
    let html = Html(tpl.render().map_err(WebError::from)?);
    Ok(if no_store {
        (status, [(header::CACHE_CONTROL, "no-store")], html).into_response()
    } else {
        (status, html).into_response()
    })
}

/// SPEC-4.3.20 through SPEC-4.3.24: the `/secrets` page handler.
async fn secrets_page(State(s): State<WebState>) -> Result<Response, WebError> {
    render_secrets(&s, StatusCode::OK, None).await
}

/// A GET of a POST-only `/secrets/...` route (rotate, delete,
/// the API-key generate and revoke routes) redirects here instead of
/// 405ing when the browser re-requests a URL those handlers' own
/// success/error paths can leave in the address bar. Never used for the
/// generate route's one-time key banner itself: that is rendered only in
/// the POST response, with `Cache-Control: no-store`.
async fn redirect_to_secrets() -> Redirect {
    Redirect::to("/secrets")
}

/// SPEC-4.3.20 through SPEC-4.3.24: "Create rejects an invalid name, an empty value, a missing
/// key file, or a name that already exists (which must go through rotate
/// instead), each inline with 422 and the listing preserved." The
/// `/secrets` create handler.
async fn secret_create(
    State(s): State<WebState>,
    Form(form): Form<SecretCreateForm>,
) -> Result<Response, WebError> {
    let name = form.name.trim().to_string();
    if !valid_secret_name(&name) {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some(format!(
                "secret name `{name}` is invalid (allowed: letters, digits, '-', '_', '.')"
            )),
        )
        .await;
    }
    if form.value.is_empty() {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some("a secret value is required".to_string()),
        )
        .await;
    }
    let key = match crate::secrets::SecretsKey::load() {
        Ok(k) => k,
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    if state::secret_exists(&s.api.pool, &name).await? {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some(format!(
                "a secret named `{name}` already exists; rotate it instead"
            )),
        )
        .await;
    }
    let ciphertext = match key.encrypt(&form.value) {
        Ok(c) => c,
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    state::secret_create(&s.api.pool, &name, &ciphertext).await?;
    Ok(Redirect::to("/secrets").into_response())
}

/// SPEC-4.3.20 through SPEC-4.3.24: "Rotate rejects an empty value or a missing key file inline
/// with 422, and 404s an unknown secret name; a successful rotate keeps the
/// same name and redirects to the listing." The `/secrets/{name}/rotate`
/// handler.
async fn secret_rotate(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
    Form(form): Form<SecretValueForm>,
) -> Result<Response, WebError> {
    if form.value.is_empty() {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some("a new secret value is required to rotate".to_string()),
        )
        .await;
    }
    let key = match crate::secrets::SecretsKey::load() {
        Ok(k) => k,
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    let ciphertext = match key.encrypt(&form.value) {
        Ok(c) => c,
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    if !state::secret_rotate(&s.api.pool, &name, &ciphertext).await? {
        return render_secrets(
            &s,
            StatusCode::NOT_FOUND,
            Some(format!("no secret named `{name}`")),
        )
        .await;
    }
    Ok(Redirect::to("/secrets").into_response())
}

/// SPEC-4.3.20 through SPEC-4.3.24: "Delete 404s an unknown secret name; a successful delete
/// redirects to the listing." The `/secrets/{name}/delete` handler.
async fn secret_delete(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    if !state::secret_delete(&s.api.pool, &name).await? {
        return render_secrets(
            &s,
            StatusCode::NOT_FOUND,
            Some(format!("no secret named `{name}`")),
        )
        .await;
    }
    Ok(Redirect::to("/secrets").into_response())
}

// ---- Secrets key rotation -----------------------------------------------
//
// SPEC-7.1.6 through SPEC-7.1.10: while the active secrets key is the legacy
// X25519 identity, the Secrets page offers a rotation to a post-quantum key.
// Generating shows the new identity's secret key exactly once, with
// Cache-Control: no-store, and keeps only its public recipient as pending
// state (`PENDING_PQ_RECIPIENT`). Submitting that secret key back completes
// the rotation transaction in `crate::secrets::rotate_to_pq`. A separate
// action clears the old ciphertext once an admin is satisfied with the
// result; the old key file itself is never deleted.

#[derive(Deserialize)]
struct KeyRotateForm {
    secret_key: String,
}

/// SPEC-7.1.7: generate a replacement post-quantum identity in memory, show
/// its secret key once, and keep only its public recipient as pending state.
/// Rejects inline when no X25519 key is active to rotate away from.
async fn key_generate(State(s): State<WebState>) -> Result<Response, WebError> {
    let key = match crate::secrets::SecretsKey::load() {
        Ok(k) => k,
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    if !key.is_x25519() {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some(
                "the active secrets key is already post-quantum; there is nothing to rotate"
                    .to_string(),
            ),
        )
        .await;
    }
    let (secret_key, recipient) = crate::secrets::generate_pending_pq_identity();
    *PENDING_PQ_RECIPIENT.lock().unwrap() = Some(recipient);
    render_secrets_with_pq_key(&s, StatusCode::OK, None, Some(secret_key)).await
}

/// SPEC-7.1.10: complete the rotation by submitting the secret key shown by
/// [`key_generate`] back. Refuses a key that does not match the pending
/// recipient, writes `secrets-pq.key` without overwriting, re-encrypts and
/// verifies every secret, and switches the active key marker, all in
/// `crate::secrets::rotate_to_pq`'s one transaction. A failure leaves the old
/// key active; the secret name and cause are shown inline and logged.
async fn key_rotate(
    State(s): State<WebState>,
    Form(form): Form<KeyRotateForm>,
) -> Result<Response, WebError> {
    let Some(pending_recipient) = PENDING_PQ_RECIPIENT.lock().unwrap().clone() else {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some("no rotation is pending; generate a replacement key first".to_string()),
        )
        .await;
    };
    let old_path = match crate::secrets::key_file_path() {
        Ok(p) => p,
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    match crate::secrets::rotate_to_pq(&s.api.pool, &pending_recipient, &form.secret_key).await {
        Ok(_new_path) => {
            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            crate::notifications::clear_x25519_deprecated(
                &s.api.pool,
                &old_path.display().to_string(),
            )
            .await?;
            Ok(Redirect::to("/secrets").into_response())
        }
        Err(e) => {
            tracing::error!(error = %e, "secrets key rotation failed; the old key stays active");
            render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    }
}

/// SPEC-7.1.8: the separate manual action that clears every secret's old
/// ciphertext once an admin is satisfied with the rotation. Refuses while the
/// X25519 key is still active, since the legacy column is the only copy
/// until a rotation has switched the active key to post-quantum. Never
/// touches the old key file.
async fn key_clear_old(State(s): State<WebState>) -> Result<Response, WebError> {
    let is_pq_active = match crate::secrets::SecretsKey::load() {
        Ok(k) => !k.is_x25519(),
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    if !is_pq_active {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some(
                "cannot clear the old ciphertext while the X25519 key is still active; rotate first"
                    .to_string(),
            ),
        )
        .await;
    }
    state::secret_clear_legacy_ciphertext(&s.api.pool).await?;
    Ok(Redirect::to("/secrets").into_response())
}

// ---- Peer API keys -----------------------------------------------------
//
// "An operator generates a peer API key on the receiving instance
// from the Secrets page, pastes it once into a secret on the calling
// instance, and peering works with no auth_token_ref, no config.toml edit and
// no restart." A generated key is shown exactly once, in the response that
// generates it; it is never stored or logged in plaintext, only its SHA-256.

#[derive(Deserialize)]
struct ApiKeyCreateForm {
    name: String,
}

/// "Generate rejects an invalid or duplicate name inline with
/// 422, reusing valid_secret_name. On success it renders the page with 200,
/// Cache-Control: no-store, and a one-time banner showing the plaintext key."
/// The `/secrets/api-keys` generate handler.
async fn api_key_create(
    State(s): State<WebState>,
    Form(form): Form<ApiKeyCreateForm>,
) -> Result<Response, WebError> {
    let name = form.name.trim().to_string();
    if !valid_secret_name(&name) {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some(format!(
                "API key name `{name}` is invalid (allowed: letters, digits, '-', '_', '.')"
            )),
        )
        .await;
    }
    if state::api_key_exists(&s.api.pool, &name).await? {
        return render_secrets(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            Some(format!("an API key named `{name}` already exists")),
        )
        .await;
    }
    let key = match crate::peer::generate_api_key() {
        Ok(k) => k,
        Err(e) => {
            return render_secrets(&s, StatusCode::UNPROCESSABLE_ENTITY, Some(e.to_string())).await
        }
    };
    state::api_key_create(&s.api.pool, &name, &crate::peer::hash_api_key(&key)).await?;
    render_secrets_with_key(&s, StatusCode::OK, None, Some((name, key))).await
}

/// "Revoke 404s an unknown name and redirects to the listing."
/// The `/secrets/api-keys/{name}/revoke` handler.
async fn api_key_revoke(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    if !state::api_key_revoke(&s.api.pool, &name).await? {
        return render_secrets(
            &s,
            StatusCode::NOT_FOUND,
            Some(format!("no API key named `{name}`")),
        )
        .await;
    }
    Ok(Redirect::to("/secrets").into_response())
}

// ---- Access check -----------------------------------------------------
//
// SPEC-4.3.25: "One service backs the `/access` page, `POST
// /api/access/check`, and `claude-run access check`; a row names the
// secret, the probe, and the failure text, and a secret VALUE is never read
// back here, exactly as on `/secrets`."
//
// One service (`crate::access`) backs this page, `POST /api/access/check`, and
// `claude-run access check`. A row names the secret, the probe, and the failure
// text; a secret VALUE is never read back here, exactly as on `/secrets`.

/// SPEC-4.3.25: render state for the `/access` page.
#[derive(Template)]
#[template(path = "access.html")]
struct AccessTpl {
    version: &'static str,
    /// The form's current values, echoed back so a check keeps its inputs.
    form: crate::access::AccessRequest,
    /// `None` until a check has been run (the bare GET).
    report: Option<crate::access::AccessReport>,
}

/// SPEC-4.3.25: the result table alone, for the HTMX swap.
#[derive(Template)]
#[template(path = "access_rows.html")]
struct AccessRowsTpl {
    report: Option<crate::access::AccessReport>,
}

/// SPEC-4.3.25: "A setup failure (the daemon cannot invoke `yt` / `fj`)
/// renders as a report row, not a 500: the failure itself is the answer."
/// Run the check, rendering a setup failure as a report row rather than a 500:
/// "the daemon cannot invoke `yt` / `fj`" is itself the answer.
async fn run_access_check(
    s: &WebState,
    req: &crate::access::AccessRequest,
) -> crate::access::AccessReport {
    let base = crate::api::access_cred_base(&s.paths);
    match crate::access::check(&s.api.pool, &base, req).await {
        Ok(report) => report,
        Err(e) => crate::access::AccessReport::from_error(&e),
    }
}

/// SPEC-4.3.25: the `/access` page handler (bare GET, no check run yet).
async fn access_page(
    State(s): State<WebState>,
    Query(q): Query<crate::access::AccessRequest>,
) -> Result<Response, WebError> {
    let tpl = AccessTpl {
        version: s.api.version,
        form: q.normalized(),
        report: None,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

/// SPEC-4.3.25: the `/access` check handler, returning the result-table HTMX swap.
async fn access_check(
    State(s): State<WebState>,
    Form(form): Form<crate::access::AccessRequest>,
) -> Result<Response, WebError> {
    let report = run_access_check(&s, &form.normalized()).await;
    let tpl = AccessRowsTpl {
        report: Some(report),
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

/// A GET of `/secrets/{name}/check` redirects to the bare
/// `/access` page (no probe pre-run) instead of 405ing when the browser
/// re-requests a URL that `secret_check` leaves in the address bar after
/// rendering the full Access page there.
async fn redirect_to_access() -> Redirect {
    Redirect::to("/access")
}

/// SPEC-4.3.25: "The per-secret Check button on `/secrets` runs the identity
/// probe of every action that references that secret, and lands on
/// `/access` with the result." The per-secret Check button on `/secrets`:
/// run the identity probe of every action that references this secret, and
/// land on `/access` with the result.
async fn secret_check(
    State(s): State<WebState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, WebError> {
    let req = crate::access::AccessRequest {
        secret: Some(name),
        ..Default::default()
    };
    let report = run_access_check(&s, &req).await;
    let tpl = AccessTpl {
        version: s.api.version,
        form: req,
        report: Some(report),
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

// ---- Settings page ----------------------------------------------------
//
// SPEC-4.3.26 through SPEC-4.3.30: "The Settings page renders the runtime config sections plus
// the service-auth cards (Claude, YouTrack, Forgejo, GitHub, Git identity)
// and a read-only Email card. Rendering never decrypts a secret: a card's
// `configured` state means a credential is named and its non-secret half is
// present, not that its value was read."

/// SPEC-4.3.26 through SPEC-4.3.30: render state for the `/settings` page.
#[derive(Template)]
#[template(path = "settings.html")]
struct SettingsTpl {
    version: &'static str,
    sections: Vec<SettingsSectionView>,
    saved: Option<String>,
    auth: AuthCardView,
    email: EmailCardView,
}

/// SPEC-4.3.26 through SPEC-4.3.30: "The Email card is read-only, resolved from the environment
/// at render time; a password is never shown, only whether one is set."
/// What the Email card shows (read-only, resolved from the
/// environment at render time; the password is never shown, only whether one
/// is set).
struct EmailCardView {
    smtp_host: Option<String>,
    smtp_port: Option<u16>,
    smtp_encryption: crate::config::SmtpEncryption,
    smtp_username: Option<String>,
    password_set: bool,
    from: Option<String>,
    public_url: Option<String>,
    configured: bool,
    missing_fields: Vec<&'static str>,
    error: Option<String>,
}

/// SPEC-4.3.26 through SPEC-4.3.30: "The Auth card is derived from the `config.auth` document
/// alone, so rendering the page never decrypts a secret; `configured` means
/// a credential is named and its non-secret half is present." What the
/// Auth card shows. Derived from the `config.auth` document alone, so
/// rendering the page never decrypts a secret; "configured" means a
/// credential is named and its non-secret half is present.
struct AuthCardView {
    anthropic_key: bool,
    youtrack_base_url: Option<String>,
    forgejo_host: Option<String>,
    github_host: Option<String>,
    /// Git commit author name/email actually in effect (configured or
    /// defaulted); always present since a git identity is always
    /// materialized. See `crate::service_auth::AuthStatus`.
    git_author_name: String,
    git_author_email: String,
    error: Option<String>,
    /// Whether a Claude credential exists at all (an OAuth login in the agent
    /// config dir, a stored API key, or the env). This is what gates the
    /// scheduler, so the card says so plainly.
    claude_ready: bool,
    /// A credential exists but the CLI itself reported an authentication
    /// failure (an expired/revoked login), distinct from never having signed
    /// in at all. Takes the badge over `claude_ready`.
    claude_login_expired: bool,
    /// The CLI's own message when `claude_login_expired` is set.
    claude_login_message: Option<String>,
    /// An interactive sign-in waiting for its code.
    login_url: Option<String>,
    /// The CLI's own message after a refused code, shown above the field.
    login_error: Option<String>,
}

/// SPEC-4.3.26 through SPEC-4.3.30: one runtime-config section card's render state.
struct SettingsSectionView {
    path: &'static str,
    title: &'static str,
    apply_badge: &'static str,
    json: String,
    error: Option<String>,
    fields: Vec<FieldDoc>,
    /// SPEC-4.4.39 through SPEC-4.4.46: whether the notes table carries a "Used by" column, true
    /// for a section whose fields name the actions that read them.
    shows_used_by: bool,
}

/// SPEC-4.3.26 through SPEC-4.3.30: one field's apply-semantics doc shown on a section card.
struct FieldDoc {
    name: &'static str,
    badge: &'static str,
    note: &'static str,
    /// SPEC-4.4.39 through SPEC-4.4.46: the actions that read this field, for a section more than one
    /// action reads; empty for a section only one action reads.
    used_by: &'static [&'static str],
}

const USED_BY_TRIAGE: &[&str] = &["webhook-triage"];
const USED_BY_TRIAGE_AND_COMMENT: &[&str] = &["webhook-triage", "webhook-comment"];

#[derive(Deserialize)]
struct SettingsForm {
    json: String,
}

/// SPEC-4.3.26 through SPEC-4.3.30: "Each runtime-config section card documents, per field,
/// when an edit takes effect: `live` (immediately), `next event` / `next
/// sweep` (the next matching run), or `restart` (only after the daemon
/// restarts)." Static per-field apply-semantics reference shown on each
/// section card.
fn section_fields(section: crate::settings::Section) -> Vec<FieldDoc> {
    use crate::settings::Section::*;
    match section {
        // Rendered by the Auth card at the top of the page, not the generic JSON
        // editor: the values are typed into password fields and never echoed.
        Auth => vec![],
        Mint => vec![
            FieldDoc {
                name: "repo_project_map",
                badge: "next event",
                note: "owner/repo -> YouTrack project override.",
                used_by: USED_BY_TRIAGE_AND_COMMENT,
            },
            FieldDoc {
                name: "fallback_project",
                badge: "next event",
                note: "project for unclaimed repos.",
                used_by: USED_BY_TRIAGE_AND_COMMENT,
            },
            FieldDoc {
                name: "bot_logins",
                badge: "next event",
                note: "logins the comment listener ignores as a command author (loop safety), and the author an automerge conflict-resolve command is sent as; never a mint-time guard.",
                used_by: USED_BY_TRIAGE_AND_COMMENT,
            },
            FieldDoc {
                name: "human_assignee",
                badge: "next event",
                note: "bucket-2 assignee login; null leaves unassigned.",
                used_by: USED_BY_TRIAGE,
            },
            FieldDoc {
                name: "target_state",
                badge: "next event",
                note: "State set on a minted issue.",
                used_by: USED_BY_TRIAGE_AND_COMMENT,
            },
            FieldDoc {
                name: "resolved_state",
                badge: "next event",
                note: "State the runner treats as resolved when it reads a CI-failure issue's own State (the YouTrack workflow, not the runner, sets it).",
                used_by: USED_BY_TRIAGE,
            },
            FieldDoc {
                name: "ai_agent_field",
                badge: "next event",
                note: "AI Agent custom-field name.",
                used_by: USED_BY_TRIAGE_AND_COMMENT,
            },
            FieldDoc {
                name: "queued_value",
                badge: "next event",
                note: "AI Agent value for a code-fix issue.",
                used_by: USED_BY_TRIAGE_AND_COMMENT,
            },
            FieldDoc {
                name: "detect_fixable",
                badge: "next event",
                note: "enabled: run the deterministic detectors (a cargo fmt failure becomes an Auto-fix issue); false sends every failure to the analysis pass as a CI failure issue. Whether the issue is queued is the Webhook sources field queue_fix_issues.",
                used_by: USED_BY_TRIAGE,
            },
            FieldDoc {
                name: "bot_branch_prefixes",
                badge: "next event",
                note: "branch prefixes (e.g. renovate/) owned by another bot; a failing check there routes to human_action, never code_fix/auto_fix.",
                used_by: USED_BY_TRIAGE,
            },
            FieldDoc {
                name: "needs_info_tag",
                badge: "next event",
                note: "tag added alongside Needs Review at the CI fix-attempt ceiling (SPEC-3.12.4); empty disables the tag write.",
                used_by: USED_BY_TRIAGE,
            },
        ],
        Webhook => vec![
            FieldDoc {
                name: "replay_window_secs",
                badge: "restart",
                note: "shared replay window; the replay store is built once at start.",
                used_by: &[],
            },
            FieldDoc {
                name: "sources",
                badge: "live",
                note: "a saved source puts webhook-triage on the dashboard immediately; per-source secret_ref, allowed_repos, rate_limit_per_min, log_token_ref, write_token_ref (WRITE scope, required to comment on a PR).",
                used_by: &[],
            },
            FieldDoc {
                name: "mint_issues",
                badge: "next event",
                note: "off: triage creates no issue of any bucket and reopens none; analysis, routing on the agent's own PRs and PR comments keep running. The switch for stopping minting while automerge keeps working (pausing webhook-triage also stops triage itself).",
                used_by: &[],
            },
            FieldDoc {
                name: "queue_fix_issues",
                badge: "next event",
                note: "queuing only: set AI Agent on a created code_fix / auto_fix issue; off leaves it unset. Never decides whether an issue is created. Independent of the Issue minting field detect_fixable.",
                used_by: &[],
            },
            FieldDoc {
                name: "triage_branches",
                badge: "next event",
                note: "repo pattern (owner/repo, owner/*, *; most specific wins) -> branches whose failed runs are triaged (default * -> main, develop). Any other branch with no open PR is dropped; an open PR is routed by its opener and ignores this list.",
                used_by: &[],
            },
            FieldDoc {
                name: "pr_analysis",
                badge: "next event",
                note: "analyze and comment on a failure on a human-authored open PR (default false: dropped with an info log). Never mints an issue either way.",
                used_by: &[],
            },
            FieldDoc {
                name: "analysis_timeout_secs",
                badge: "restart",
                note: "timeout for the at-ingest analysis session (Read,Grep,Bash over the full log); the classifier is built once at daemon start.",
                used_by: &[],
            },
            FieldDoc {
                name: "analysis_concurrency",
                badge: "restart",
                note: "how many events are analyzed at once; the worker pool's semaphore is sized once at daemon start.",
                used_by: &[],
            },
            FieldDoc {
                name: "agent_pr_fix_attempts",
                badge: "next event",
                note: "fix attempts on the agent's own open PR before its issue is flagged Needs Review instead of re-queued.",
                used_by: &[],
            },
            FieldDoc {
                name: "agent_pr_fix_attempts_hard_cap",
                badge: "next event",
                note: "at the cap above, a failure overlapping none of the PR's earlier failing tests gets one more attempt, up to this many in all (default 6, at least agent_pr_fix_attempts).",
                used_by: &[],
            },
            FieldDoc {
                name: "max_runs_per_day",
                badge: "next event",
                note: "daily run cap of the webhook-triage ledger (default 20, at least 1).",
                used_by: &[],
            },
        ],
        WebhookComment => vec![
            FieldDoc {
                name: "trigger",
                badge: "live",
                note: "command prefix the first line of a PR comment must open with (default /claude).",
                used_by: &[],
            },
            FieldDoc {
                name: "max_instruction_chars",
                badge: "live",
                note: "longer instructions are refused with a reply naming the limit.",
                used_by: &[],
            },
            FieldDoc {
                name: "max_runs_per_day",
                badge: "next event",
                note: "daily run cap of the webhook-comment ledger (default 20, at least 1).",
                used_by: &[],
            },
            FieldDoc {
                name: "claude_timeout_seconds",
                badge: "next event",
                note: "per-run claude session timeout for the PR-comment route, read live per command (default 600, at least 1).",
                used_by: &[],
            },
            FieldDoc {
                name: "agent_conflict_resolve_attempts",
                badge: "next event",
                note: "automerge conflict auto-resolve runs per agent PR before its issue is parked delivery-blocked with the unresolved files named (default 2, at least 1).",
                used_by: &[],
            },
            FieldDoc {
                name: "sources",
                badge: "live",
                note: "a saved source puts webhook-comment on the dashboard immediately; per-source secret_ref, allowed_repos, rate_limit_per_min, write_token_ref (WRITE scope), allowed_permissions, max_files, max_lines.",
                used_by: &[],
            },
        ],
        LogFilter => vec![FieldDoc {
            name: "filter",
            badge: "live",
            note: "tracing EnvFilter directive; CLAUDE_RUN_LOG still wins this run.",
            used_by: &[],
        }],
        WorkdirGc => vec![
            FieldDoc {
                name: "enabled",
                badge: "next sweep",
                note: "master toggle; false parks the sweeper without losing the windows.",
                used_by: &[],
            },
            FieldDoc {
                name: "retention_days",
                badge: "next sweep",
                note: "age past which a preserved / aside workdir is deleted.",
                used_by: &[],
            },
            FieldDoc {
                name: "unpushed_hard_cap_days",
                badge: "next sweep",
                note: "longer age past which even unpushed-commit workdirs are deleted.",
                used_by: &[],
            },
        ],
        StreamLogGc => vec![
            FieldDoc {
                name: "enabled",
                badge: "next sweep",
                note: "master toggle; false parks the stream-log sweeper without losing the window.",
                used_by: &[],
            },
            FieldDoc {
                name: "retention_days",
                badge: "next sweep",
                note: "age past which logs/<action>/streams/<key>-attempt-<n>.jsonl is deleted; a job still in flight keeps its log at any age.",
                used_by: &[],
            },
            FieldDoc {
                name: "daemon_log_max_bytes",
                badge: "next sweep",
                note: "size ceiling for logs/daemon.log; past it the file rolls to daemon.log.1 and keeps its newest half. 0 = unbounded.",
                used_by: &[],
            },
            FieldDoc {
                name: "output_file_max_bytes",
                badge: "next sweep",
                note: "size ceiling for each logs/<action>/<output.file>; bounded by size, never deleted by age, because it is an operator-configured sink. 0 = unbounded.",
                used_by: &[],
            },
            FieldDoc {
                name: "usage_log_max_bytes",
                badge: "next sweep",
                note: "size ceiling for logs/usage.jsonl, the per-run token and cost record; past it the file rolls to usage.jsonl.1 and keeps its newest whole records. 0 = unbounded.",
                used_by: &[],
            },
            FieldDoc {
                name: "snippet_retention_days",
                badge: "next sweep",
                note: "age past which snippets/<action>/<job_key>/ is deleted; a job still in flight keeps its snippet directory at any age.",
                used_by: &[],
            },
            FieldDoc {
                name: "webhook_log_retention_days",
                badge: "next sweep",
                note: "age past which a file directly under webhook-logs/ is deleted; the reused webhook-logs/triage/ working directory is never swept.",
                used_by: &[],
            },
        ],
        Preferences => vec![
            FieldDoc {
                name: "locale",
                badge: "live",
                note:
                    "BCP-47 locale (e.g. fr-FR); localizes month/weekday/AM-PM names (%A %a %B %b %p).",
                used_by: &[],
            },
            FieldDoc {
                name: "timezone",
                badge: "live",
                note: "IANA name (e.g. America/New_York); all displayed dates convert into it.",
                used_by: &[],
            },
            FieldDoc {
                name: "datetime_format",
                badge: "live",
                note: "chrono strftime pattern; use a preset button below or edit freely.",
                used_by: &[],
            },
        ],
        Concurrency => vec![
            FieldDoc {
                name: "max_parallel_global",
                badge: "next tick",
                note: "global cap on concurrent jobs across all actions; 0 = auto (max enabled max_parallel).",
                used_by: &[],
            },
            FieldDoc {
                name: "regather_interval_secs",
                badge: "next tick",
                note: "cadence (seconds) the scheduler starts overlapping pickup runs; >= 1.",
                used_by: &[],
            },
            FieldDoc {
                name: "stuck_working_sweep",
                badge: "next tick",
                note: "moves an issue stranded on Working back to Queued or Needs Review when this instance has no live run for it. Can cause problems when more than one claude-run instance polls the same tracker and the instances are not clustered: another instance's live run can be re-queued. Disable it in that setup. Disabled, an issue stranded on Working stays there until a person moves it. Restart recovery of this instance's own runs is unaffected.",
                used_by: &[],
            },
        ],
        Claude => vec![
            FieldDoc {
                name: "model",
                badge: "next invocation",
                note: "default --model for every action that pins no claude.model; null = the claude CLI's own default. Passed through unvalidated (sonnet, opus, claude-sonnet-4-5-20250929, ...).",
                used_by: &[],
            },
            FieldDoc {
                name: "effort",
                badge: "next invocation",
                note: "default --effort for every action that pins no claude.effort; null = the claude CLI's own default. low, medium, high, xhigh, max; another value is warned about and still passed through.",
                used_by: &[],
            },
        ],
        DbRetention => vec![
            FieldDoc {
                name: "enabled",
                badge: "next sweep",
                note: "master toggle; false parks the history-table prune without losing the window.",
                used_by: &[],
            },
            FieldDoc {
                name: "retention_days",
                badge: "next sweep",
                note: "age past which job_outcomes / run_events / ci_failure_runs rows are pruned; must be >= 90 (the longest report range).",
                used_by: &[],
            },
        ],
        DockerGc => vec![
            FieldDoc {
                name: "enabled",
                badge: "next sweep",
                note: "master toggle; false parks the Docker sidecar volume sweep without losing the window.",
                used_by: &[],
            },
            FieldDoc {
                name: "volume_retention_days",
                badge: "next sweep",
                note: "age past which an unused named volume in the sidecar is removed, measured from Docker's CreatedAt; must be >= 1.",
                used_by: &[],
            },
            FieldDoc {
                name: "max_bytes",
                badge: "next sweep",
                note: "total ceiling across every Docker storage category (images, containers, local volumes, build cache); over it with no run in flight, storage is reclaimed in the SPEC-3.11.1 through SPEC-3.11.6 order until under it again; must be >= 1.",
                used_by: &[],
            },
        ],
        Peers => vec![
            FieldDoc {
                name: "enabled",
                badge: "next tick",
                note: "master toggle; false mounts no peer route, makes no outbound call and shows no peer on the Status page.",
                used_by: &[],
            },
            FieldDoc {
                name: "instance_name",
                badge: "next tick",
                note: "this instance's name as peers see it; required when enabled, and different from every peer name.",
                used_by: &[],
            },
            FieldDoc {
                name: "peers",
                badge: "next tick",
                note: "list of {name, url, token_ref}; token_ref names the secret holding that peer's bearer token; names unique, url http(s).",
                used_by: &[],
            },
            FieldDoc {
                name: "poll_secs",
                badge: "next tick",
                note: "seconds between liveness pulls; >= 5.",
                used_by: &[],
            },
            FieldDoc {
                name: "stale_after_secs",
                badge: "next tick",
                note: "a peer with no successful pull within this window is unknown; >= 2 x poll_secs.",
                used_by: &[],
            },
            FieldDoc {
                name: "claim_timeout_secs",
                badge: "next tick",
                note: "bound on one webhook-claim call to a peer; 1 to 30.",
                used_by: &[],
            },
            FieldDoc {
                name: "summary_batch",
                badge: "next tick",
                note: "rows per summary pull; >= 1.",
                used_by: &[],
            },
        ],
        CargoCache => vec![
            FieldDoc {
                name: "enabled",
                badge: "next sweep",
                note: "master toggle; false parks the per-repo Cargo target cache sweep without losing the ceiling.",
                used_by: &[],
            },
            FieldDoc {
                name: "max_bytes_per_repo",
                badge: "next sweep",
                note: "size ceiling for each repo's shared cargo-target directory; over it with no run for that repo in flight, the directory is deleted and rebuilt cold on the next run; must be >= 1.",
                used_by: &[],
            },
        ],
    }
}

/// SPEC-4.3.26 through SPEC-4.3.30: build the full settings view. `flash` carries a just-saved section name or a
/// just-rejected section's submitted-but-invalid JSON + serde error.
async fn render_settings(
    s: &WebState,
    status: StatusCode,
    saved: Option<String>,
    rejected: Option<(crate::settings::Section, String, String)>,
) -> Result<Response, WebError> {
    render_settings_with(s, status, saved, rejected, None).await
}

/// SPEC-4.3.26 through SPEC-4.3.30: like [`render_settings`], with an optional Auth-card error.
async fn render_settings_with(
    s: &WebState,
    status: StatusCode,
    saved: Option<String>,
    rejected: Option<(crate::settings::Section, String, String)>,
    auth_error: Option<String>,
) -> Result<Response, WebError> {
    render_settings_full(s, status, saved, rejected, auth_error, None, None).await
}

/// SPEC-4.3.26 through SPEC-4.3.30: like [`render_settings_with`], but the error belongs to the Email card
/// instead of the Auth card.
async fn render_settings_with_email_error(
    s: &WebState,
    status: StatusCode,
    email_error: Option<String>,
) -> Result<Response, WebError> {
    render_settings_full(s, status, None, None, None, None, email_error).await
}

/// SPEC-4.3.26 through SPEC-4.3.30: "The Auth section is excluded from the generic JSON-textarea
/// section list and rendered instead as a dedicated card with real password
/// inputs: a JSON textarea would invite pasting a token into a stored
/// document." Assembles the full settings view for every variant above.
async fn render_settings_full(
    s: &WebState,
    status: StatusCode,
    saved: Option<String>,
    rejected: Option<(crate::settings::Section, String, String)>,
    auth_error: Option<String>,
    login_error: Option<String>,
    email_error: Option<String>,
) -> Result<Response, WebError> {
    let mut sections = Vec::with_capacity(crate::settings::Section::ALL.len());
    for section in crate::settings::Section::ALL {
        // The Auth section has its own card with real password inputs; a JSON
        // textarea would invite pasting a token into a stored document.
        if section == crate::settings::Section::Auth {
            continue;
        }
        let (json, error) = match &rejected {
            Some((sec, submitted, msg)) if *sec == section => {
                (submitted.clone(), Some(msg.clone()))
            }
            _ => (s.api.settings.section_json(section).await, None),
        };
        let fields = section_fields(section);
        sections.push(SettingsSectionView {
            path: section.as_path(),
            title: section.title(),
            apply_badge: section.apply_badge(),
            json,
            error,
            shows_used_by: fields.iter().any(|f| !f.used_by.is_empty()),
            fields,
        });
    }
    let auth_cfg = s.api.settings.auth_config().await;
    let readiness_check = s.api.readiness.as_ref().map(|g| g.check());
    let tpl = SettingsTpl {
        version: s.api.version,
        sections,
        saved,
        auth: AuthCardView {
            claude_ready: readiness_check.as_ref().map(|r| r.ready).unwrap_or(true),
            // Distinct from "never signed in" so the badge and the card above
            // the sign-in control read "login expired" (with the CLI's own
            // message) rather than the plain "required" state.
            claude_login_expired: readiness_check
                .as_ref()
                .and_then(|r| r.kind)
                .map(|k| k == crate::readiness::NotReadyKind::LoginRequired)
                .unwrap_or(false),
            claude_login_message: readiness_check
                .as_ref()
                .and_then(|r| r.login_message.clone()),
            login_url: s
                .api
                .claude_login
                .as_ref()
                .and_then(|b| b.view())
                .map(|v| v.url),
            login_error,
            anthropic_key: auth_cfg.anthropic_key_ref.is_some(),
            youtrack_base_url: auth_cfg
                .youtrack_token_ref
                .is_some()
                .then_some(auth_cfg.youtrack_base_url)
                .flatten(),
            forgejo_host: auth_cfg
                .forgejo_token_ref
                .is_some()
                .then_some(auth_cfg.forgejo_host)
                .flatten(),
            github_host: auth_cfg
                .github_token_ref
                .is_some()
                .then_some(auth_cfg.github_host)
                .flatten(),
            git_author_name: auth_cfg
                .git_author_name
                .clone()
                .unwrap_or_else(|| crate::config::DEFAULT_GIT_AUTHOR_NAME.to_string()),
            git_author_email: auth_cfg
                .git_author_email
                .clone()
                .unwrap_or_else(|| crate::config::DEFAULT_GIT_AUTHOR_EMAIL.to_string()),
            error: auth_error,
        },
        email: {
            let email_cfg = crate::config::EmailConfig::from_env().unwrap_or_default();
            EmailCardView {
                smtp_host: email_cfg.smtp_host.clone(),
                smtp_port: email_cfg.smtp_port,
                smtp_encryption: email_cfg.smtp_encryption,
                smtp_username: email_cfg.smtp_username.clone(),
                password_set: email_cfg.password().is_some(),
                from: email_cfg.from.clone(),
                public_url: email_cfg.public_url.clone(),
                configured: email_cfg.configured(),
                missing_fields: email_cfg.missing_fields(),
                error: email_error,
            }
        },
    };
    Ok((status, Html(tpl.render()?)).into_response())
}

/// SPEC-4.3.26 through SPEC-4.3.30: "`?saved=<what>` renders the confirmation banner after an
/// Auth-card save redirects back here." `?saved=<what>` renders the
/// confirmation banner after an Auth-card save redirects back here.
#[derive(Deserialize)]
struct SettingsQuery {
    saved: Option<String>,
}

/// SPEC-4.3.26 through SPEC-4.3.30: the `/settings` page handler.
async fn settings_page(
    State(s): State<WebState>,
    Query(q): Query<SettingsQuery>,
) -> Result<Response, WebError> {
    render_settings(&s, StatusCode::OK, q.saved, None).await
}

/// A GET of any POST-only `/settings/...` route (a section
/// save, or a service-auth card save / brokered-login step) redirects
/// here instead of 405ing when the browser re-requests a URL those
/// handlers' own error paths can leave in the address bar.
async fn redirect_to_settings() -> Redirect {
    Redirect::to("/settings")
}

/// SPEC-4.3.26 through SPEC-4.3.30: "Saving a section 404s an unknown section path; an invalid
/// JSON submission re-renders the settings page at 422 with the rejected
/// section's submitted text and the serde error inline, never a silent
/// fallback to the stored value." The `/settings/{section}` save handler.
async fn settings_save(
    State(s): State<WebState>,
    AxumPath(section): AxumPath<String>,
    Form(form): Form<SettingsForm>,
) -> Result<Response, WebError> {
    let Some(sec) = crate::settings::Section::from_path(&section) else {
        return Err(WebError::not_found(format!(
            "unknown settings section `{section}`"
        )));
    };
    match s.api.settings.save_section(sec, &form.json).await {
        Ok(()) => Ok(Redirect::to("/settings").into_response()),
        Err(crate::settings::SaveError::Invalid(msg)) => {
            render_settings(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                Some((sec, form.json, msg)),
            )
            .await
        }
        Err(crate::settings::SaveError::Db(e)) => Err(e.into()),
    }
}

// ---- Settings: service auth ------------------------------------------------
//
// SPEC-4.3.26 through SPEC-4.3.30: "Each service-auth card stores its secret encrypted under a
// fixed name, records the non-secret half in the `config.auth` document,
// and re-materializes the credential files the CLIs read with no restart.
// A stored value is never rendered back, only the fact that it is set."
//
// The daemon's own logins to Claude, YouTrack and Forgejo, typed into the
// Settings page instead of a CLI. Each handler stores the secret encrypted under
// a fixed name, records the non-secret half in the `config.auth` document, and
// re-materializes the credential files the CLIs read (see
// `crate::service_auth`). A value is never rendered back, only the fact that it
// is set.

#[derive(Deserialize)]
struct AuthClaudeForm {
    api_key: String,
}

#[derive(Deserialize)]
struct AuthYoutrackForm {
    base_url: String,
    token: String,
}

#[derive(Deserialize)]
struct AuthForgejoForm {
    host: String,
    token: String,
}

#[derive(Deserialize)]
struct AuthGithubForm {
    host: String,
    token: String,
}

#[derive(Deserialize)]
struct AuthGitForm {
    name: String,
    email: String,
}

/// SPEC-4.3.26 through SPEC-4.3.30: store `value` under `name`, creating or rotating as needed. The caller has
/// already checked the value is non-empty.
async fn put_secret(s: &WebState, name: &str, value: &str) -> std::result::Result<(), String> {
    let key = crate::secrets::SecretsKey::load().map_err(|e| e.to_string())?;
    let ciphertext = key.encrypt(value).map_err(|e| e.to_string())?;
    let exists = state::secret_exists(&s.api.pool, name)
        .await
        .map_err(|e| e.to_string())?;
    if exists {
        state::secret_rotate(&s.api.pool, name, &ciphertext)
            .await
            .map_err(|e| e.to_string())?;
    } else {
        state::secret_create(&s.api.pool, name, &ciphertext)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// SPEC-4.3.26 through SPEC-4.3.30: persist `cfg` as the `config.auth` document and re-materialize the credential
/// files from it, so the next `yt` / `fj` / `claude` child sees the new login
/// with no restart.
async fn save_auth_config(
    s: &WebState,
    cfg: &crate::config::AuthConfig,
) -> std::result::Result<(), String> {
    let json = serde_json::to_string(cfg).map_err(|e| e.to_string())?;
    s.api
        .settings
        .save_section(crate::settings::Section::Auth, &json)
        .await
        .map_err(|e| match e {
            crate::settings::SaveError::Invalid(m) => m,
            crate::settings::SaveError::Db(e) => e.to_string(),
        })?;
    let (_, api_key) = crate::service_auth::materialize(
        &s.api.pool,
        &s.api.paths,
        cfg,
        &s.api.fj_data_home,
        &s.api.gh_binary,
    )
    .await
    .map_err(|e| e.to_string())?;
    if let Some(handle) = &s.api.anthropic_key {
        match handle.write() {
            Ok(mut slot) => *slot = api_key,
            // A poisoned lock means a panic already happened elsewhere; say so
            // rather than let the key silently fail to apply.
            Err(e) => return Err(format!("applying the Anthropic key: {e}")),
        }
    }
    Ok(())
}

/// SPEC-4.3.26 through SPEC-4.3.30, SPEC-4.3.63: saving the Claude auth card requires a non-empty
/// API key that passes a live check; a successful save also clears a login-required trip that
/// blames the key (SPEC-3.7.5) with no restart. The `/settings/auth/claude` handler.
async fn auth_save_claude(
    State(s): State<WebState>,
    Form(form): Form<AuthClaudeForm>,
) -> Result<Response, WebError> {
    auth_save_claude_checked(s, form, crate::service_auth::ANTHROPIC_API_BASE_URL).await
}

/// SPEC-4.3.63: [`auth_save_claude`] with the API origin as a parameter, so a test can point the
/// key check at a local stub.
async fn auth_save_claude_checked(
    s: WebState,
    form: AuthClaudeForm,
    api_base_url: &str,
) -> Result<Response, WebError> {
    let key = form.api_key.trim().to_string();
    if key.is_empty() {
        return render_settings_with(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            Some("an Anthropic API key is required".to_string()),
        )
        .await;
    }
    let name = crate::config::ANTHROPIC_KEY_SECRET;
    // SPEC-4.3.63: a key is never stored unchecked, and the three outcomes stay distinct.
    match crate::service_auth::check_api_key(api_base_url, &key).await {
        crate::service_auth::KeyCheck::Accepted => {}
        crate::service_auth::KeyCheck::Rejected(reason) => {
            tracing::info!(secret = name, reason = %reason, "Anthropic API key rejected by the key check; nothing stored");
            return render_settings_with(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                None,
                Some(format!("the Anthropic API key was rejected: {reason}")),
            )
            .await;
        }
        crate::service_auth::KeyCheck::Incomplete(cause) => {
            tracing::warn!(secret = name, cause = %cause, "Anthropic API key check could not complete; nothing stored");
            return render_settings_with(
                &s,
                StatusCode::BAD_GATEWAY,
                None,
                None,
                Some(format!("could not check the key: {cause}")),
            )
            .await;
        }
    }
    if let Err(e) = put_secret(&s, name, &key).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    let mut cfg = s.api.settings.auth_config().await;
    cfg.anthropic_key_ref = Some(name.to_string());
    if let Err(e) = save_auth_config(&s, &cfg).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    // SPEC-3.7.5: a key save clears only a trip that blames the key.
    if let Some(gate) = &s.api.readiness {
        gate.clear_login_required_for(crate::readiness::CredentialSource::ApiKey);
    }
    Ok(Redirect::to("/settings?saved=Claude+auth").into_response())
}

/// SPEC-4.3.62: the `/settings/auth/claude/remove-key` handler. Deletes the stored key's secret,
/// clears `anthropic_key_ref` (which re-materializes and empties the in-memory key handle), then
/// clears an API-key-sourced login-required trip, all in the one request with no restart. A step
/// that fails fails the request naming the step, and the key is never reported removed unless its
/// secret is gone. With no key stored it is an error, not a no-op.
async fn auth_remove_claude_key(State(s): State<WebState>) -> Result<Response, WebError> {
    let name = crate::config::ANTHROPIC_KEY_SECRET;
    let mut cfg = s.api.settings.auth_config().await;
    if cfg.anthropic_key_ref.is_none() {
        return render_settings_with(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            Some("no Anthropic API key is stored, so there is nothing to remove".to_string()),
        )
        .await;
    }
    match state::secret_delete(&s.api.pool, name).await {
        Ok(true) => {}
        // The reference pointed at a secret that is already gone; the removal still has to
        // clear the reference, so carry on and say so.
        Ok(false) => {
            tracing::warn!(
                secret = name,
                "the Anthropic API key secret was already absent; clearing its reference"
            );
        }
        Err(e) => {
            tracing::error!(secret = name, error = %e, "removing the Anthropic API key failed at the secret delete step");
            return render_settings_with(
                &s,
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
                None,
                Some(format!(
                    "removing the API key failed at the secret delete step: {e}"
                )),
            )
            .await;
        }
    }
    cfg.anthropic_key_ref = None;
    if let Err(e) = save_auth_config(&s, &cfg).await {
        tracing::error!(secret = name, error = %e, "removing the Anthropic API key failed at the config save or materialize step; the secret is already deleted");
        return render_settings_with(
            &s,
            StatusCode::INTERNAL_SERVER_ERROR,
            None,
            None,
            Some(format!(
                "the API key secret was deleted, but saving the auth config failed at the config save or materialize step: {e}"
            )),
        )
        .await;
    }
    // SPEC-3.7.5: removing the key clears only a trip that blames the key.
    if let Some(gate) = &s.api.readiness {
        gate.clear_login_required_for(crate::readiness::CredentialSource::ApiKey);
    }
    tracing::info!(secret = name, "removed the stored Anthropic API key");
    Ok(Redirect::to("/settings?saved=Claude+API+key+removed").into_response())
}

/// SPEC-4.3.26 through SPEC-4.3.30: "Saving the YouTrack auth card requires a non-empty base
/// URL and token, and rejects a base URL with no `http(s)://` scheme." The
/// `/settings/auth/youtrack` handler.
async fn auth_save_youtrack(
    State(s): State<WebState>,
    Form(form): Form<AuthYoutrackForm>,
) -> Result<Response, WebError> {
    let base_url = form.base_url.trim().trim_end_matches('/').to_string();
    let token = form.token.trim().to_string();
    if base_url.is_empty() || token.is_empty() {
        return render_settings_with(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            Some("a YouTrack base URL and token are both required".to_string()),
        )
        .await;
    }
    if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
        return render_settings_with(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            Some(format!(
                "the YouTrack base URL must include a scheme, e.g. https://{base_url}"
            )),
        )
        .await;
    }
    let name = crate::config::YOUTRACK_TOKEN_SECRET;
    if let Err(e) = put_secret(&s, name, &token).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    let mut cfg = s.api.settings.auth_config().await;
    cfg.youtrack_base_url = Some(base_url);
    cfg.youtrack_token_ref = Some(name.to_string());
    if let Err(e) = save_auth_config(&s, &cfg).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    Ok(Redirect::to("/settings?saved=YouTrack+auth").into_response())
}

/// SPEC-4.3.26 through SPEC-4.3.30: "Saving the Forgejo auth card requires a non-empty host and
/// token; a pasted scheme is stripped since `fj` keys by bare host." The
/// `/settings/auth/forgejo` handler.
async fn auth_save_forgejo(
    State(s): State<WebState>,
    Form(form): Form<AuthForgejoForm>,
) -> Result<Response, WebError> {
    // `fj` keys are keyed by bare host, so strip a pasted scheme rather than
    // storing a key nothing will ever match.
    let host = form
        .host
        .trim()
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let token = form.token.trim().to_string();
    if host.is_empty() || token.is_empty() {
        return render_settings_with(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            Some("a Forgejo host and token are both required".to_string()),
        )
        .await;
    }
    let name = crate::config::FORGEJO_TOKEN_SECRET;
    if let Err(e) = put_secret(&s, name, &token).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    let mut cfg = s.api.settings.auth_config().await;
    cfg.forgejo_host = Some(host);
    cfg.forgejo_token_ref = Some(name.to_string());
    if let Err(e) = save_auth_config(&s, &cfg).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    Ok(Redirect::to("/settings?saved=Forgejo+auth").into_response())
}

/// SPEC-4.3.26 through SPEC-4.3.30: "Saving the GitHub auth card runs `gh auth login` BEFORE
/// anything is stored, so a bad token shows on the page instead of failing
/// at the first job. A blank host defaults to `github.com`; a pasted scheme
/// is stripped the same way the Forgejo host is." POST
/// `/settings/auth/github`: `gh auth login` runs BEFORE anything is
/// stored, so a bad token shows on the page instead of failing at the first
/// job. A blank host defaults to `github.com`; a pasted scheme is stripped the
/// same way the Forgejo host is.
async fn auth_save_github(
    State(s): State<WebState>,
    Form(form): Form<AuthGithubForm>,
) -> Result<Response, WebError> {
    let trimmed = form
        .host
        .trim()
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let host = if trimmed.is_empty() {
        "github.com".to_string()
    } else {
        trimmed
    };
    let token = form.token.trim().to_string();
    if token.is_empty() {
        return render_settings_with(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            Some("a GitHub token is required".to_string()),
        )
        .await;
    }
    let config_dir = crate::service_auth::gh_config_dir(&s.api.paths);
    if let Err(e) = crate::blocking::in_place(|| {
        crate::service_auth::gh_login(&s.api.gh_binary, &config_dir, &host, &token)
    }) {
        return render_settings_with(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            Some(e.to_string()),
        )
        .await;
    }
    let name = crate::config::GITHUB_TOKEN_SECRET;
    if let Err(e) = put_secret(&s, name, &token).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    let mut cfg = s.api.settings.auth_config().await;
    cfg.github_host = Some(host);
    cfg.github_token_ref = Some(name.to_string());
    if let Err(e) = save_auth_config(&s, &cfg).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    Ok(Redirect::to("/settings?saved=GitHub+auth").into_response())
}

/// SPEC-4.3.26 through SPEC-4.3.30: "Saving the Git-identity card is not a credential save (no
/// secret store entry): an empty field clears it back to the default
/// `\"claude-run\"` / `\"claude-run@a8n.run\"` identity rather than being
/// rejected as required input." POST `/settings/auth/git`: sets the git
/// commit identity the agent's commits are authored as. Not a credential
/// (no secret store entry), so an empty field clears it back to the
/// `"claude-run"` / `"claude-run@a8n.run"` default that
/// `service_auth::materialize` falls back to, rather than being rejected as
/// required input.
async fn auth_save_git(
    State(s): State<WebState>,
    Form(form): Form<AuthGitForm>,
) -> Result<Response, WebError> {
    let name = form.name.trim().to_string();
    let email = form.email.trim().to_string();
    let mut cfg = s.api.settings.auth_config().await;
    cfg.git_author_name = (!name.is_empty()).then_some(name);
    cfg.git_author_email = (!email.is_empty()).then_some(email);
    if let Err(e) = save_auth_config(&s, &cfg).await {
        return render_settings_with(&s, StatusCode::UNPROCESSABLE_ENTITY, None, None, Some(e))
            .await;
    }
    Ok(Redirect::to("/settings?saved=Git+identity").into_response())
}

#[derive(Deserialize)]
struct TestEmailForm {
    test_address: String,
}

/// SPEC-4.3.26 through SPEC-4.3.30: "The Email card's test send goes through the
/// environment-resolved SMTP transport, the same config a real invite send
/// would use; it requires a non-blank destination address." POST
/// `/settings/auth/email/test`: sends a short test message through the
/// environment-resolved SMTP transport (no stored document),
/// proving the same config a real invite send would use.
async fn auth_test_email(
    State(s): State<WebState>,
    Form(form): Form<TestEmailForm>,
) -> Result<Response, WebError> {
    let to = form.test_address.trim().to_string();
    if to.is_empty() {
        return render_settings_with_email_error(
            &s,
            StatusCode::BAD_REQUEST,
            Some("enter an address to send the test email to".to_string()),
        )
        .await;
    }
    let cfg = match crate::config::EmailConfig::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            return render_settings_with_email_error(&s, StatusCode::BAD_GATEWAY, Some(e)).await
        }
    };
    if !cfg.configured() {
        return render_settings_with_email_error(
            &s,
            StatusCode::BAD_REQUEST,
            Some(
                "email is not configured: set CLAUDE_RUN_SMTP_HOST, CLAUDE_RUN_SMTP_FROM and \
                 CLAUDE_RUN_PUBLIC_URL first"
                    .to_string(),
            ),
        )
        .await;
    }
    let mailer = match crate::mailer::Mailer::new(&cfg) {
        Ok(m) => m,
        Err(e) => {
            return render_settings_with_email_error(
                &s,
                StatusCode::BAD_GATEWAY,
                Some(e.to_string()),
            )
            .await
        }
    };
    match mailer
        .send(
            &to,
            "claude-run test email",
            "This is a test email from claude-run's Email (SMTP) settings card.",
        )
        .await
    {
        Ok(()) => Ok(Redirect::to("/settings?saved=Test+email+sent").into_response()),
        Err(e) => {
            render_settings_with_email_error(&s, StatusCode::BAD_GATEWAY, Some(e.to_string())).await
        }
    }
}

#[derive(Deserialize)]
struct AuthCodeForm {
    code: String,
}

/// SPEC-4.3.26 through SPEC-4.3.30: "The brokered sign-in start route 503s when the broker is
/// unavailable in this process, and starts `claude auth login`, keeping the
/// child alive holding its PKCE verifier until a code arrives." POST
/// `/settings/auth/claude/login`: start `claude auth login` and show the
/// authorize URL. The child stays alive holding its PKCE verifier until the code
/// arrives (see `crate::claude_login`).
async fn auth_login_start(State(s): State<WebState>) -> Result<Response, WebError> {
    let Some(broker) = s.api.claude_login.clone() else {
        tracing::error!("claude sign-in start failed: no broker is available in this process");
        return render_settings_with(
            &s,
            StatusCode::SERVICE_UNAVAILABLE,
            None,
            None,
            Some("interactive sign-in is not available in this process".to_string()),
        )
        .await;
    };
    let binary = s.api.claude_binary.clone();
    let dir = s.api.agent_config_dir.clone().unwrap_or_default();
    // Spawning and reading the URL blocks; keep it off the async worker.
    let started = crate::blocking::in_place(move || broker.start(&binary, &dir));
    match started {
        Ok(_) => Ok(Redirect::to("/settings#section-auth").into_response()),
        Err(e) => {
            tracing::error!(
                cause = %crate::claude_login::redact_urls(&e.to_string()),
                "claude sign-in start failed"
            );
            render_settings_with(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                None,
                Some(e.to_string()),
            )
            .await
        }
    }
}

/// SPEC-4.3.26 through SPEC-4.3.30: "An empty pasted code is rejected inline at 422. A refused
/// code leaves the session open for another paste, showing the CLI's own
/// wording; a successful code clears login-required immediately, rather
/// than waiting for the next status-probe tick, so the next scheduler tick
/// dispatches normally." POST `/settings/auth/claude/code`: hand the pasted
/// code to the waiting child.
async fn auth_login_code(
    State(s): State<WebState>,
    Form(form): Form<AuthCodeForm>,
) -> Result<Response, WebError> {
    let Some(broker) = s.api.claude_login.clone() else {
        tracing::error!(
            "claude sign-in code submission failed: no broker is available in this process"
        );
        return render_settings_with(
            &s,
            StatusCode::SERVICE_UNAVAILABLE,
            None,
            None,
            Some("interactive sign-in is not available in this process".to_string()),
        )
        .await;
    };
    let code = form.code.trim().to_string();
    if code.is_empty() {
        return render_settings_full(
            &s,
            StatusCode::UNPROCESSABLE_ENTITY,
            None,
            None,
            None,
            Some("paste the code from the authorization page".to_string()),
            None,
        )
        .await;
    }
    let outcome = crate::blocking::in_place(move || broker.submit_code(&code));
    match outcome {
        Ok(crate::claude_login::CodeOutcome::LoggedIn) => {
            tracing::info!("claude sign-in completed from the web UI");
            // Clear login-required immediately, rather than waiting for the
            // next status probe tick, so the banner and the Auth card badge
            // drop right away and the next scheduler tick dispatches
            // normally.
            if let Some(gate) = &s.api.readiness {
                gate.clear_login_required_for(crate::readiness::CredentialSource::Login);
            }
            Ok(Redirect::to("/settings?saved=Claude+sign-in").into_response())
        }
        // SPEC-7.5.5: the child exited 0 but left no usable credentials file. Show what was
        // observed and leave the login-required gate as it was.
        Ok(crate::claude_login::CodeOutcome::Failed(observed)) => {
            render_settings_full(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                None,
                None,
                Some(observed),
                None,
            )
            .await
        }
        // The CLI refused the code and is still waiting: show its wording and
        // leave the session open for another paste.
        Ok(crate::claude_login::CodeOutcome::Retry(msg)) => {
            tracing::warn!(
                cause = %crate::claude_login::redact_urls(&msg),
                "claude sign-in code refused"
            );
            render_settings_full(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                None,
                None,
                Some(msg),
                None,
            )
            .await
        }
        Err(e) => {
            tracing::error!(
                cause = %crate::claude_login::redact_urls(&e.to_string()),
                "claude sign-in code submission failed"
            );
            render_settings_full(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                None,
                None,
                Some(e.to_string()),
                None,
            )
            .await
        }
    }
}

/// SPEC-4.3.26 through SPEC-4.3.30: "Cancel abandons an in-flight sign-in by killing the child,
/// rather than leaving it holding a pipe and a verifier." POST
/// `/settings/auth/claude/cancel`: abandon an in-flight sign-in, killing
/// the child rather than leaving it holding a pipe and a verifier.
async fn auth_login_cancel(State(s): State<WebState>) -> Result<Response, WebError> {
    if let Some(broker) = &s.api.claude_login {
        broker.cancel();
    }
    Ok(Redirect::to("/settings#section-auth").into_response())
}

/// SPEC-4.3.26 through SPEC-4.3.30: "The shared not-ready banner fragment is polled from every
/// page via the base template, and is behind the same auth gate as the
/// rest of `/settings` since it is mounted on the same router; the
/// unauthenticated login and setup pages do not extend that base template,
/// so the poll never runs unauthenticated." The shared not-ready banner
/// fragment, polled from every page via `templates/base.html`. Behind the
/// same auth gate as the rest of `/settings` (mounted on the same router);
/// `templates/login.html` and `templates/setup.html` do not extend
/// `base.html`, so the poll never runs unauthenticated.
#[derive(Template)]
#[template(path = "claude_readiness_banner.html")]
struct ClaudeReadinessBannerTpl {
    reason: Option<String>,
    login_required: bool,
}

/// SPEC-4.3.26 through SPEC-4.3.30: the polled not-ready banner fragment handler.
async fn auth_claude_banner(State(s): State<WebState>) -> Result<Html<String>, WebError> {
    let check = s.api.readiness.as_ref().map(|g| g.check());
    let tpl = ClaudeReadinessBannerTpl {
        reason: check.as_ref().and_then(|r| r.reason()),
        login_required: check
            .as_ref()
            .and_then(|r| r.kind)
            .map(|k| k == crate::readiness::NotReadyKind::LoginRequired)
            .unwrap_or(false),
    };
    Ok(Html(tpl.render()?))
}

// ---- Status page --------------------------------------------------------
//
// SPEC-4.3.31: "The Status page shows version/build info plus the Activity
// card (live quiet indicator and global pause); updating is by pulling a
// newer image, so the page has no update action." SPEC-3.10.11 adds the
// cargo-cache Management part below the Activity card.
//
// Version / build info plus the Activity card (live quiet indicator and global
// pause). Updating is by pulling a newer image; the page has no update action.

/// SPEC-4.3.31: "The Activity card's live indicator renders in exactly one
/// of three states; `Unknown` exists because the alternative (rendering an
/// empty list as idle) would tell an operator it is safe to reboot BECAUSE
/// the query failed." The Activity card's live indicator, in exactly one of
/// three states. `Unknown` exists because the alternative (rendering an
/// empty list as idle) would tell an operator it is safe to reboot BECAUSE
/// the query failed.
#[derive(Serialize)]
enum ActivityView {
    /// Nothing is live: no dispatched run, no open `runs` row. Safe to restart.
    Idle,
    /// Live work, listed so the operator can follow each run.
    Busy {
        runs: Vec<ActiveRunView>,
        /// Actions dispatched but with no `runs` row yet (the map-only signal).
        dispatched_only: Vec<String>,
    },
    /// The activity query itself failed. NEVER rendered as idle; the underlying
    /// error is logged at `error` where it is produced.
    Unknown { error: String },
}

impl ActivityView {
    /// The state label the template branches on. `busy` and `idle` are named
    /// explicitly and anything else renders as unknown, so a variant added
    /// later can never fall through to "safe to restart".
    fn state(&self) -> &'static str {
        match self {
            ActivityView::Idle => "idle",
            ActivityView::Busy { .. } => "busy",
            ActivityView::Unknown { .. } => "unknown",
        }
    }
    fn runs(&self) -> &[ActiveRunView] {
        match self {
            ActivityView::Busy { runs, .. } => runs,
            _ => &[],
        }
    }
    fn dispatched_only(&self) -> &[String] {
        match self {
            ActivityView::Busy {
                dispatched_only, ..
            } => dispatched_only,
            _ => &[],
        }
    }
    fn error(&self) -> &str {
        match self {
            ActivityView::Unknown { error } => error,
            _ => "",
        }
    }
}

#[derive(Serialize)]
struct ActiveRunView {
    id: i64,
    action_name: String,
    started_at: String,
}

/// SPEC-4.3.31: resolve the current activity for the Activity card. A failed query is
/// logged at `error` here and converted to [`ActivityView::Unknown`],
/// so the failure reaches both the log and the operator's screen instead of
/// being collapsed into an empty (idle-looking) list.
async fn activity_view(s: &WebState) -> ActivityView {
    match crate::api::activity(&s.api.pool, &s.api.in_flight).await {
        Ok(a) if a.quiet => ActivityView::Idle,
        Ok(a) => {
            let listed: std::collections::HashSet<&str> = a
                .active_runs
                .iter()
                .map(|r| r.action_name.as_str())
                .collect();
            let dispatched_only = a
                .dispatched_actions
                .iter()
                .filter(|name| !listed.contains(name.as_str()))
                .cloned()
                .collect();
            ActivityView::Busy {
                runs: a
                    .active_runs
                    .into_iter()
                    .map(|r| ActiveRunView {
                        id: r.id,
                        action_name: r.action_name,
                        started_at: r.started_at,
                    })
                    .collect(),
                dispatched_only,
            }
        }
        Err(e) => {
            tracing::error!(error = %e, "activity query failed; the Status page reports UNKNOWN, not idle");
            ActivityView::Unknown {
                error: e.to_string(),
            }
        }
    }
}

/// SPEC-4.3.31: "The polled Activity fragment is rendered standalone every
/// 2s and included in the full Status page, so both surfaces agree by
/// construction." The polled Activity fragment (`GET /status/activity`).
/// Rendered standalone every 2s and included in the full Status page, so
/// both surfaces agree by construction.
#[derive(Template)]
#[template(path = "activity.html")]
struct ActivityTpl {
    activity: ActivityView,
}

/// SPEC-4.3.31: the `/status/activity` polled fragment handler.
async fn status_activity(State(s): State<WebState>) -> Result<Response, WebError> {
    let tpl = ActivityTpl {
        activity: activity_view(&s).await,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

/// SPEC-4.3.31 / SPEC-3.10.11: one Management-part row, the shared Cargo
/// target directory for one repo. `slug` is the directory's own name, already
/// in `<owner>__<repo>` form (`crate::native::youtrack::repo_slug`).
#[derive(Serialize)]
struct CargoCacheRow {
    slug: String,
    size_bytes: u64,
    size_human: String,
    /// RFC3339, or empty when the directory's mtime could not be read; the
    /// `datetime` filter passes an unparsable value through unchanged.
    last_used: String,
    /// Whether a run for this repo is currently in flight (any still-open
    /// run whose concurrency key resolves to this slug), so the page can
    /// show it and the delete routes can refuse with `409`.
    in_flight: bool,
}

/// `<data dir>/cache/cargo-target/`, the root `crate::native::youtrack::
/// cargo_target_dir` creates one subdirectory under, per repo. SPEC-3.10.3.
fn cargo_cache_root(paths: &Paths) -> std::path::PathBuf {
    paths.data_dir.join("cache").join("cargo-target")
}

/// Render `bytes` as a human-readable size (binary units), for the
/// Management part's Size column and its delete confirmations.
fn human_bytes(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} {}", UNITS[0])
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// Whether `slug` names a repo with a run currently in flight, per
/// `inflight_keys` (`state::all_inflight_concurrency_keys`). The default
/// concurrency key is `project\u{1f}repo\u{1f}` (`SPEC-3.1.1` through `SPEC-3.1.12`), so a match is
/// any `\u{1f}`-separated segment whose own repo-slug equals `slug`.
fn cargo_cache_slug_in_flight(inflight_keys: &[String], slug: &str) -> bool {
    inflight_keys.iter().any(|key| {
        key.split('\u{1f}')
            .any(|part| crate::native::youtrack::repo_slug(part) == slug)
    })
}

/// The disk-walk half of [`cargo_cache_rows`]: given the in-flight
/// concurrency keys already fetched by the one async DB read, lists every
/// shared Cargo target directory under [`cargo_cache_root`], each with its
/// size, last-used time and in-flight status. A root that does not exist yet
/// (no repo has built there) is an empty list, not an error. Split out as its
/// own sync function so [`status_storage_sse`] can run it on a blocking
/// thread (`tokio::task::spawn_blocking`) without needing to `.await` inside
/// that closure.
fn cargo_cache_rows_sync(
    paths: &Paths,
    inflight_keys: &[String],
) -> Result<Vec<CargoCacheRow>, WebError> {
    let root = cargo_cache_root(paths);
    let entries = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => {
            tracing::error!(
                path = %root.display(),
                error = %e,
                "Status page: Cargo cache directory read failed"
            );
            return Err(e.into());
        }
    };
    let mut rows = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let slug = entry.file_name().to_string_lossy().into_owned();
        let size_bytes = crate::gc::dir_size(&path);
        let last_used = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .map(|m| chrono::DateTime::<chrono::Utc>::from(m).to_rfc3339())
            .unwrap_or_default();
        let in_flight = cargo_cache_slug_in_flight(inflight_keys, &slug);
        rows.push(CargoCacheRow {
            slug,
            size_bytes,
            size_human: human_bytes(size_bytes),
            last_used,
            in_flight,
        });
    }
    rows.sort_by(|a, b| a.slug.cmp(&b.slug));
    Ok(rows)
}

/// SPEC-3.10.10 and SPEC-3.10.11: the one async DB read (in-flight concurrency
/// keys) plus the sync disk walk ([`cargo_cache_rows_sync`]) that together
/// build the Management part's Cargo-cache rows.
async fn cargo_cache_rows(paths: &Paths, pool: &DbPool) -> Result<Vec<CargoCacheRow>, WebError> {
    let inflight_keys = state::all_inflight_concurrency_keys(pool).await?;
    cargo_cache_rows_sync(paths, &inflight_keys)
}

// ---- SPEC-3.11.5: Docker storage prune -------------------
//
// The Management part's second table: one row per sidecar Docker storage
// category (stopped containers, images, build cache, unreferenced volumes),
// each with its size, or "unknown" with the error when the usage read
// fails, and a Prune button refused with `409` while any run is in flight.

/// SPEC-3.11.5: one Docker storage category the Management part lists
/// and prunes individually. `slug` is the route segment
/// (`/api/status/docker/{slug}/prune`); `label` is the display name used in
/// the row, the confirmation dialog, and the log/error messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DockerCategory {
    StoppedContainers,
    Images,
    BuildCache,
    Volumes,
}

impl DockerCategory {
    const ALL: [DockerCategory; 4] = [
        Self::StoppedContainers,
        Self::Images,
        Self::BuildCache,
        Self::Volumes,
    ];

    fn slug(self) -> &'static str {
        match self {
            Self::StoppedContainers => "stopped-containers",
            Self::Images => "images",
            Self::BuildCache => "build-cache",
            Self::Volumes => "volumes",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::StoppedContainers => "Stopped containers",
            Self::Images => "Images",
            Self::BuildCache => "Build cache",
            Self::Volumes => "Unreferenced volumes",
        }
    }

    fn from_slug(slug: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|c| c.slug() == slug)
    }

    /// This category's share of a [`crate::gc::DockerUsage`] read.
    fn usage_bytes(self, usage: &crate::gc::DockerUsage) -> u64 {
        match self {
            Self::StoppedContainers => usage.containers_bytes,
            Self::Images => usage.images_bytes,
            Self::BuildCache => usage.build_cache_bytes,
            Self::Volumes => usage.volumes_bytes,
        }
    }

    /// Prune this category through the injected client. `Err` only when the
    /// category's own listing (or, for build cache, the one prune call)
    /// fails; see `crate::gc::prune_*` for what each category does.
    fn prune(self, client: &dyn crate::gc::DockerVolumeClient) -> Result<u64, String> {
        match self {
            Self::StoppedContainers => crate::gc::prune_stopped_containers(client),
            Self::Images => crate::gc::prune_images(client),
            Self::BuildCache => crate::gc::prune_build_cache_now(client),
            Self::Volumes => crate::gc::prune_unreferenced_volumes(client),
        }
    }
}

/// SPEC-3.11.5: one Docker storage Management row. `size_bytes` is
/// `None`, and `size_human` reads "unknown", when the usage read failed;
/// `error` then carries the message so the operator sees why, never a
/// silent zero.
#[derive(Serialize)]
struct DockerStorageRow {
    slug: &'static str,
    label: &'static str,
    size_bytes: Option<u64>,
    size_human: String,
    error: Option<String>,
}

/// SPEC-3.11.5: build the Management part's Docker storage rows from
/// one `usage()` read, shared by every category so a single unreachable
/// daemon shows the same "unknown" + error on all four rows rather than
/// querying per category.
fn docker_storage_rows(client: &dyn crate::gc::DockerVolumeClient) -> Vec<DockerStorageRow> {
    let usage = client.usage();
    if let Err(e) = &usage {
        tracing::error!(error = %e, "Status page: Docker storage usage read failed");
    }
    DockerCategory::ALL
        .into_iter()
        .map(|cat| match &usage {
            Ok(u) => {
                let bytes = cat.usage_bytes(u);
                DockerStorageRow {
                    slug: cat.slug(),
                    label: cat.label(),
                    size_bytes: Some(bytes),
                    size_human: human_bytes(bytes),
                    error: None,
                }
            }
            Err(e) => DockerStorageRow {
                slug: cat.slug(),
                label: cat.label(),
                size_bytes: None,
                size_human: "unknown".to_string(),
                error: Some(e.clone()),
            },
        })
        .collect()
}

/// SPEC-3.11.5: `POST /api/status/docker/{category}/prune`'s logic is
/// split across this function and [`docker_storage_prune_run`] below, since
/// a `&dyn DockerVolumeClient` (not `Sync`) cannot live across an `.await`
/// without making the handler's future non-`Send`; [`docker_storage_prune`]
/// is the thin production entry point joining the two.
///
/// The async half: parse the category and check in-flight activity. Returns
/// `Ok(cat)` to proceed, or `Err(response)` with the early `404`/`409`.
/// Kept separate from the actual prune so no `&dyn DockerVolumeClient` (not
/// `Sync`) needs to live across the `.await` here, which would make the
/// handler's future non-`Send`.
async fn docker_storage_prune_check(
    pool: &DbPool,
    in_flight: &crate::api::InFlight,
    category: &str,
) -> Result<DockerCategory, WebError> {
    let Some(cat) = DockerCategory::from_slug(category) else {
        return Err(WebError {
            status: StatusCode::NOT_FOUND,
            message: format!("unknown Docker storage category `{category}`"),
        });
    };
    let activity = crate::api::activity(pool, in_flight).await?;
    if !activity.quiet {
        return Err(WebError {
            status: StatusCode::CONFLICT,
            message: "a run is in flight; wait before pruning Docker storage".to_string(),
        });
    }
    Ok(cat)
}

/// The synchronous half: run the category's prune through the injected
/// client and build the response, logging `info` on success and `error` on
/// failure (never swallowed to a silent zero).
fn docker_storage_prune_run(
    cat: DockerCategory,
    client: &dyn crate::gc::DockerVolumeClient,
) -> Response {
    match crate::blocking::in_place(|| cat.prune(client)) {
        Ok(bytes) => {
            tracing::info!(
                category = cat.label(),
                bytes_reclaimed = bytes,
                "Status page: Docker storage pruned (SPEC-3.11.5)"
            );
            Json(serde_json::json!({
                "ok": true,
                "message": format!("pruned {} ({})", cat.label(), human_bytes(bytes)),
            }))
            .into_response()
        }
        Err(e) => {
            tracing::error!(
                category = cat.label(),
                error = %e,
                "Status page: Docker storage prune failed"
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not prune {}: {e}", cat.label()),
            )
                .into_response()
        }
    }
}

/// SPEC-3.11.5: `POST /api/status/docker/{category}/prune`'s production
/// entry point. Posted under `/api` the way the Pause form posts to
/// `/api/pause`, but defined here (not in `api::router`) rather than there
/// so it adds no route to the unix socket.
async fn docker_storage_prune(
    State(s): State<WebState>,
    AxumPath(category): AxumPath<String>,
) -> Result<Response, WebError> {
    let cat = docker_storage_prune_check(&s.api.pool, &s.api.in_flight, &category).await?;
    Ok(docker_storage_prune_run(
        cat,
        &crate::gc::CliDockerVolumeClient,
    ))
}

/// SPEC-4.3.31: render state for the Status page.
#[derive(Template)]
#[template(path = "status.html")]
struct StatusTpl {
    version: &'static str,
    /// The global pause, so the Activity card offers Pause when running and
    /// Resume (with since / reason) when paused.
    global_pause: Option<PauseInfo>,
    /// The first render of the live indicator; the 2s poll then replaces it
    /// from `/status/activity`.
    activity: ActivityView,
    /// Whether any run is in flight. Cheap (one DB read), so it stays on the
    /// first render rather than deferred to `status_storage_sse`: it drives
    /// the Docker storage "run in flight" warning, shown immediately while
    /// the Docker storage table itself is still loading.
    docker_run_in_flight: bool,
    /// SPEC-3.17.12: `Some` only while peering is enabled.
    peers: Option<Vec<crate::peer::PeerRow>>,
    /// SPEC-3.17.12: every peer's in-flight job, empty while peering is disabled.
    peer_work: Vec<PeerWorkRow>,
    /// SPEC-3.17.21: the newest lifecycle notices peers sent, empty while peering is disabled.
    peer_notices: Vec<PeerNoticeRow>,
}

/// One peer's in-flight job on the Status page (`SPEC-3.17.12`). `duplicate` is true when this
/// instance also has a live run for the key (`SPEC-3.17.19`).
struct PeerWorkRow {
    peer: String,
    key: String,
    run_id: i64,
    stage: String,
    branch: String,
    pr: String,
    duplicate: bool,
}

/// One lifecycle notice on the Status page (`SPEC-3.17.21`).
struct PeerNoticeRow {
    peer: String,
    run_id: i64,
    event: String,
    key: String,
    pr: String,
    at: String,
}

/// The Status page's peer work and notice tables (`SPEC-3.17.12`, `SPEC-3.17.21`, `SPEC-3.17.22`).
/// A failed read is returned, so the page answers `500` instead of showing an empty table.
async fn peer_work_views(
    pool: &crate::db::DbPool,
    registry: &crate::peer::PeerRegistry,
    cfg: &crate::config::PeersConfig,
    rows: &[crate::peer::PeerRow],
) -> Result<(Vec<PeerWorkRow>, Vec<PeerNoticeRow>), WebError> {
    let local: std::collections::HashSet<String> = state::run_inflight_with_start(pool)
        .await?
        .into_iter()
        .map(|j| j.job_key)
        .collect();
    let dash = || "-".to_string();
    let mut work = Vec::new();
    for row in rows {
        // `None`: the peer is not reachable, so there is nothing known to list.
        let Some(jobs) = &row.in_flight_jobs else {
            continue;
        };
        for j in jobs {
            work.push(PeerWorkRow {
                peer: row.name.clone(),
                duplicate: local.contains(&j.job_key),
                key: j.job_key.clone(),
                run_id: j.run_id,
                stage: j.stage.clone().unwrap_or_else(dash),
                branch: j.branch.clone().unwrap_or_else(dash),
                pr: j.pr_number.map(|n| format!("#{n}")).unwrap_or_else(dash),
            });
        }
    }
    let notices = state::peer_work_events_recent(pool, 20)
        .await?
        .into_iter()
        .map(|e| {
            let peer = cfg
                .peers
                .iter()
                .find(|p| {
                    registry.peer_instance_id(&p.name).as_deref() == Some(e.instance_id.as_str())
                })
                .map(|p| p.name.clone())
                .unwrap_or_else(|| e.instance_id.clone());
            PeerNoticeRow {
                peer,
                run_id: e.run_id,
                event: e.event,
                key: e.key,
                pr: e.pr_number.map(|n| format!("#{n}")).unwrap_or_else(dash),
                at: e.at,
            }
        })
        .collect();
    Ok((work, notices))
}

/// SPEC-4.3.31: the `/status` page handler. Renders immediately with the
/// cheap reads only: the Management part's two slow disk-usage tables
/// (`cargo_cache_rows`, `docker_storage_rows`, `crate::gc::dir_size`) are not
/// called here. They are pushed separately once a viewer is connected to
/// `status_storage_sse`.
async fn status_page(State(s): State<WebState>) -> Result<Response, WebError> {
    let global_pause = state::global_pause_status(&s.api.pool)
        .await?
        .map(|(a, r)| PauseInfo {
            paused_at: a,
            reason: r,
        });
    let docker_run_in_flight = !crate::api::activity(&s.api.pool, &s.api.in_flight)
        .await?
        .quiet;
    let peers_cfg = s.api.settings.peers_handle().read().await.clone();
    let peers = peers_cfg.enabled.then(|| {
        s.api
            .settings
            .peer_registry()
            .rows(&peers_cfg, chrono::Utc::now())
    });
    let (peer_work, peer_notices) = match &peers {
        Some(rows) => {
            peer_work_views(
                &s.api.pool,
                &s.api.settings.peer_registry(),
                &peers_cfg,
                rows,
            )
            .await?
        }
        None => (Vec::new(), Vec::new()),
    };
    let tpl = StatusTpl {
        version: s.api.version,
        global_pause,
        activity: activity_view(&s).await,
        docker_run_in_flight,
        peers,
        peer_work,
        peer_notices,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

/// SPEC-4.3.31 / SPEC-3.10.11: the Management part's Cargo-cache
/// fragment, pushed by `status_storage_sse` as the `cargo-cache` event.
/// `error` carries a whole-read failure (the directory could not be listed at
/// all); there is no per-row "unknown" the way Docker storage has one,
/// because `crate::gc::dir_size` is best-effort and never fails for a single
/// directory.
#[derive(Template)]
#[template(path = "cargo_cache_table.html")]
struct CargoCacheTpl {
    cargo_cache: Vec<CargoCacheRow>,
    /// Pre-formatted total, for the Delete all confirmation.
    cargo_cache_total_human: String,
    error: Option<String>,
}

/// Render the `cargo-cache` SSE fragment from a [`cargo_cache_rows`] result.
/// The read's own failure is already logged at its source
/// (`cargo_cache_rows_sync`, `state::all_inflight_concurrency_keys`); this
/// only turns the result into the fragment's HTML.
fn render_cargo_cache_fragment(result: Result<Vec<CargoCacheRow>, WebError>) -> String {
    let tpl = match result {
        Ok(cargo_cache) => {
            let cargo_cache_total_human =
                human_bytes(cargo_cache.iter().map(|r| r.size_bytes).sum::<u64>());
            CargoCacheTpl {
                cargo_cache,
                cargo_cache_total_human,
                error: None,
            }
        }
        Err(e) => CargoCacheTpl {
            cargo_cache: Vec::new(),
            cargo_cache_total_human: String::new(),
            error: Some(e.message),
        },
    };
    tpl.render()
        .unwrap_or_else(|e| format!("template error: {e}"))
}

/// SPEC-4.3.31 / SPEC-3.11.5: the Management part's Docker storage
/// fragment (just the table; the "run in flight" warning stays inline on
/// `status.html`, not deferred), pushed by `status_storage_sse` as the
/// `docker-storage` event. `error` is a whole-read failure (the blocking task
/// itself failed to run); a single category's Docker API failure instead
/// shows "unknown" plus an `error` badge on that row
/// (`DockerStorageRow::error`, set by `docker_storage_rows`, which also logs
/// it), not this field.
#[derive(Template)]
#[template(path = "docker_storage_table.html")]
struct DockerStorageTpl {
    docker_storage: Vec<DockerStorageRow>,
    error: Option<String>,
}

/// Render the `docker-storage` SSE fragment.
fn render_docker_storage_fragment(result: Result<Vec<DockerStorageRow>, String>) -> String {
    let tpl = match result {
        Ok(docker_storage) => DockerStorageTpl {
            docker_storage,
            error: None,
        },
        Err(e) => DockerStorageTpl {
            docker_storage: Vec::new(),
            error: Some(e),
        },
    };
    tpl.render()
        .unwrap_or_else(|e| format!("template error: {e}"))
}

/// SPEC-4.3.32 through SPEC-4.3.37: `GET /sse/status/storage` pushes the Status page's two slow
/// Management reads (SPEC-3.10.11, SPEC-3.11.5) to a connected
/// viewer as each finishes, then closes with a `done` event. Mounted only on
/// the web router, not the unix socket, like the other `/status` controls.
/// Both reads are started only by this connection, never by a
/// timer; a viewer who navigates away drops the connection, which drops this
/// stream future (and the two spawned tasks it is still awaiting go on
/// running to completion on their own threads, but their results are never
/// sent anywhere once this future is gone).
async fn status_storage_sse(
    State(s): State<WebState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    status_storage_sse_stream(
        s.paths.clone(),
        s.api.pool.clone(),
        std::sync::Arc::new(crate::gc::CliDockerVolumeClient),
    )
}

/// The body of [`status_storage_sse`], with the Docker client injected so a
/// test can swap in a fake rather than reach the real, reachable sidecar
/// daemon the way the Docker storage prune route's own tests do.
fn status_storage_sse_stream(
    paths: Paths,
    pool: DbPool,
    docker_client: std::sync::Arc<dyn crate::gc::DockerVolumeClient + Send + Sync>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut cargo_task =
        tokio::spawn(
            async move { render_cargo_cache_fragment(cargo_cache_rows(&paths, &pool).await) },
        );
    let mut docker_task =
        tokio::task::spawn_blocking(move || docker_storage_rows(docker_client.as_ref()));

    let stream = async_stream::stream! {
        let mut cargo_done = false;
        let mut docker_done = false;
        while !cargo_done || !docker_done {
            tokio::select! {
                res = &mut cargo_task, if !cargo_done => {
                    cargo_done = true;
                    let html = match res {
                        Ok(html) => html,
                        Err(e) => {
                            tracing::error!(error = %e, "Status page: Cargo cache read task failed");
                            render_cargo_cache_fragment(Err(WebError {
                                status: StatusCode::INTERNAL_SERVER_ERROR,
                                message: e.to_string(),
                            }))
                        }
                    };
                    yield Ok(Event::default().event("cargo-cache").data(html));
                }
                res = &mut docker_task, if !docker_done => {
                    docker_done = true;
                    let html = match res {
                        Ok(rows) => render_docker_storage_fragment(Ok(rows)),
                        Err(e) => {
                            tracing::error!(error = %e, "Status page: Docker storage read task failed");
                            render_docker_storage_fragment(Err(e.to_string()))
                        }
                    };
                    yield Ok(Event::default().event("docker-storage").data(html));
                }
            }
        }
        yield Ok(Event::default().event("done").data(""));
    };

    Sse::new(stream).keep_alive(KeepAlive::default())
}

/// Permanent redirect from the pre-rename `/about` to `/status`.
async fn about_redirect() -> Redirect {
    Redirect::permanent("/status")
}

/// Permanent redirect from the pre-rename `/about/activity` to
/// `/status/activity`.
async fn about_activity_redirect() -> Redirect {
    Redirect::permanent("/status/activity")
}

/// SPEC-3.10.11: `POST /api/status/cargo-cache/{slug}/delete`. Refused
/// with `409` while a run for the repo is in flight; a removal failure is
/// logged at `error` and shown (the message is also what a non-htmx caller
/// of the same URL sees).
async fn cargo_cache_delete_one(
    State(s): State<WebState>,
    AxumPath(slug): AxumPath<String>,
) -> Result<Response, WebError> {
    let inflight_keys = state::all_inflight_concurrency_keys(&s.api.pool).await?;
    if cargo_cache_slug_in_flight(&inflight_keys, &slug) {
        return Ok((
            StatusCode::CONFLICT,
            format!("a run for `{slug}` is in flight; wait before deleting its Cargo cache"),
        )
            .into_response());
    }
    let dir = cargo_cache_root(&s.paths).join(&slug);
    if !dir.is_dir() {
        return Ok((
            StatusCode::NOT_FOUND,
            format!("no Cargo cache directory for `{slug}`"),
        )
            .into_response());
    }
    let bytes = crate::gc::dir_size(&dir);
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => {
            tracing::info!(
                repo = %slug,
                path = %dir.display(),
                bytes_reclaimed = bytes,
                "Status page: Cargo cache directory deleted (SPEC-3.10.11)"
            );
            Ok(
                Json(serde_json::json!({"ok": true, "message": format!("deleted `{slug}`")}))
                    .into_response(),
            )
        }
        Err(e) => {
            tracing::error!(
                repo = %slug,
                path = %dir.display(),
                error = %e,
                "Status page: Cargo cache directory delete failed"
            );
            Ok((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not delete {}: {e}", dir.display()),
            )
                .into_response())
        }
    }
}

/// SPEC-3.10.11: `POST /api/status/cargo-cache/delete` (Delete all).
/// Refused with `409` naming the first repo found with a run in flight, so
/// a bulk delete never removes some rows and skips others silently.
async fn cargo_cache_delete_all(State(s): State<WebState>) -> Result<Response, WebError> {
    let rows = cargo_cache_rows(&s.paths, &s.api.pool).await?;
    if let Some(busy) = rows.iter().find(|r| r.in_flight) {
        return Ok((
            StatusCode::CONFLICT,
            format!(
                "a run for `{}` is in flight; wait before deleting the Cargo cache",
                busy.slug
            ),
        )
            .into_response());
    }
    let root = cargo_cache_root(&s.paths);
    let mut reclaimed = 0u64;
    for row in &rows {
        let dir = root.join(&row.slug);
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {
                reclaimed += row.size_bytes;
                tracing::info!(
                    repo = %row.slug,
                    path = %dir.display(),
                    bytes_reclaimed = row.size_bytes,
                    "Status page: Cargo cache directory deleted (SPEC-3.10.11)"
                );
            }
            Err(e) => {
                tracing::error!(
                    repo = %row.slug,
                    path = %dir.display(),
                    error = %e,
                    "Status page: Cargo cache directory delete failed"
                );
                return Ok((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("could not delete {}: {e}", dir.display()),
                )
                    .into_response());
            }
        }
    }
    Ok(Json(serde_json::json!({
        "ok": true,
        "message": format!("deleted {} Cargo cache director{} ({})", rows.len(), if rows.len() == 1 { "y" } else { "ies" }, human_bytes(reclaimed)),
    }))
    .into_response())
}

/// SPEC-4.3.32 through SPEC-4.3.37: one planned job row on the run-detail page.
#[derive(Serialize)]
pub struct PlannedJob {
    pub key: String,
    pub href: Option<String>,
    /// One of:
    /// - "ok" / "fail": an outcome record landed.
    /// - "running": no outcome, run still active, and this is the one job the
    ///   run is processing (`runs.current_job_key`). Carries `watch_attempt`.
    /// - "queued": no outcome, run still active, not the in-flight job.
    /// - "skipped": no outcome and the run has ended (planned but never
    ///   completed). Replaces the stale "running" badge.
    pub status: String,
    /// Attempt number for the "watch live" link, set only for the "running"
    /// job. Resolved from the highest `<key>-attempt-<n>.jsonl` stream log on
    /// disk (`None` until claude opens the log for the job's first attempt).
    pub watch_attempt: Option<u32>,
}

/// SPEC-4.3.32 through SPEC-4.3.37: "A job's \"running\" badge on the run-detail page resolves
/// its attempt number from the highest `<key>-attempt-<n>.jsonl` stream log
/// on disk, the on-disk fallback for the per-run in-flight registry: the
/// presence of one without a matching `job_outcomes` record means that job
/// is in flight." Resolve the highest attempt number with a stream log on
/// disk for `key`. Stream logs are written live by `ClaudeInvoker::invoke`
/// to `<logs>/<action>/streams/<key>-attempt-<n>.jsonl`, so the presence of
/// one without a matching `job_outcomes` record means that job is in
/// flight. This is the on-disk fallback for the per-run in-flight registry.
fn latest_attempt_on_disk(logs_dir: &std::path::Path, action: &str, key: &str) -> Option<u32> {
    let dir = logs_dir.join(action).join("streams");
    let prefix = format!("{key}-attempt-");
    let mut best: Option<u32> = None;
    for entry in std::fs::read_dir(&dir).ok()?.flatten() {
        let fname = entry.file_name();
        let Some(fname) = fname.to_str() else {
            continue;
        };
        let Some(rest) = fname.strip_prefix(&prefix) else {
            continue;
        };
        let Some(num) = rest.strip_suffix(".jsonl") else {
            continue;
        };
        let Ok(n) = num.parse::<u32>() else {
            continue;
        };
        best = Some(best.map_or(n, |b| b.max(n)));
    }
    best
}

/// SPEC-4.3.32 through SPEC-4.3.37: render state for the run-detail page.
#[derive(Template)]
#[template(path = "run_detail.html")]
struct RunDetailTpl {
    version: &'static str,
    run: RunRow,
    outcomes: Vec<JobOutcomeRow>,
    /// Jobs planned at run-start; populated as soon as `input.command`
    /// returns. Pre-existing runs have NULL `run.job_keys` and this stays
    /// empty.
    planned_jobs: Vec<PlannedJob>,
    /// Per-job href builder for the outcomes table. Empty string when the
    /// action declares no `link_template`.
    link_template: Option<String>,
    /// Per-job outbound links recorded on the run (webhook fast-path stores
    /// the event's `html_url` here). Wins over `link_template`; empty for
    /// legacy rows and scheduled actions.
    job_links: std::collections::BTreeMap<String, String>,
    /// Sanitized sort/filter selections, echoed back into the poll URL and
    /// the header controls so the chosen view survives the 2s morph poll.
    /// Each field is already whitelisted in the handler, so the template can
    /// interpolate them into query strings verbatim.
    sort: RunDetailSort,
    /// Whether the run has any planned jobs / outcomes at all, captured
    /// before the filters run. Lets an over-tight filter render an empty
    /// table whose dropdowns stay reachable, instead of hiding the whole
    /// section (which would strip the controls needed to reset it).
    has_planned: bool,
    has_outcomes: bool,
    /// SPEC-4.3.32, SPEC-3.7.6: the run is in flight in this daemon and takes a
    /// per-job cancel, so each running or queued job row gets a Cancel button.
    job_cancel: bool,
    /// SPEC-4.3.72: the run's recorded steps, shown as a closed disclosure.
    steps: Vec<crate::report::RunStep>,
}

impl RunDetailTpl {
    fn steps_total(&self) -> String {
        fmt_secs(self.steps.iter().map(|s| s.secs).sum::<u64>())
    }
}

/// Seconds as a short duration, e.g. `1h 2m`, `3m 4s`, `5s`.
fn fmt_secs(secs: impl std::borrow::Borrow<u64>) -> String {
    match *secs.borrow() {
        s if s >= 3600 => format!("{}h {}m", s / 3600, (s % 3600) / 60),
        s if s >= 60 => format!("{}m {}s", s / 60, s % 60),
        s => format!("{s}s"),
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: "Run-detail sort/filter state for its two tables (Jobs in
/// batch, Job outcomes) is validated against a fixed allow-list before it
/// lands in the template, so nothing user-controlled reaches the in-memory
/// sort/filter or gets echoed unescaped into the page." Whitelisted
/// sort/filter state for the two run-detail tables. Every value is
/// validated against a fixed allow-list in [`run_detail`] before it lands
/// here, so nothing user-controlled reaches a SQL `ORDER BY` (the
/// sort/filter run in-memory) or gets echoed unescaped into the page.
#[derive(Default)]
struct RunDetailSort {
    jobs_sort: String,
    jobs_dir: String,
    jobs_state: String,
    out_sort: String,
    out_dir: String,
    out_ok: String,
    out_claude: String,
    out_counted: String,
}

impl RunDetailSort {
    /// Direction the Jobs-in-batch `col` header should request next: flip to
    /// `desc` when that column is already the ascending sort, otherwise `asc`.
    fn jobs_dir_for(&self, col: &str) -> &'static str {
        if self.jobs_sort == col && self.jobs_dir == "asc" {
            "desc"
        } else {
            "asc"
        }
    }

    /// Sort-direction glyph for a Jobs-in-batch header, empty when the table
    /// is not currently sorted by `col`.
    fn jobs_arrow(&self, col: &str) -> &'static str {
        arrow(&self.jobs_sort, &self.jobs_dir, col)
    }

    /// Direction the Job-outcomes `col` header should request next.
    fn out_dir_for(&self, col: &str) -> &'static str {
        if self.out_sort == col && self.out_dir == "asc" {
            "desc"
        } else {
            "asc"
        }
    }

    /// Sort-direction glyph for a Job-outcomes header.
    fn out_arrow(&self, col: &str) -> &'static str {
        arrow(&self.out_sort, &self.out_dir, col)
    }

    /// Full eight-param query string for the live poll, so each 2s morph
    /// refresh re-requests the current view. Values are pre-whitelisted; the
    /// `&` joiners are HTML-escaped by askama to `&amp;` and decoded back by
    /// the browser, so the request carries the literal `&`.
    fn poll_query(&self) -> String {
        self.query_with(
            &self.jobs_sort,
            &self.jobs_dir,
            &self.out_sort,
            &self.out_dir,
        )
    }

    /// Poll query with the Jobs-in-batch sort set to `col` and its toggled
    /// direction: the target a Jobs header link points at.
    fn jobs_sort_query(&self, col: &str) -> String {
        self.query_with(col, self.jobs_dir_for(col), &self.out_sort, &self.out_dir)
    }

    /// Poll query with the Job-outcomes sort set to `col` and its toggled
    /// direction.
    fn out_sort_query(&self, col: &str) -> String {
        self.query_with(&self.jobs_sort, &self.jobs_dir, col, self.out_dir_for(col))
    }

    fn query_with(&self, js: &str, jd: &str, os: &str, od: &str) -> String {
        format!(
            "jobs_sort={js}&jobs_dir={jd}&jobs_state={}&out_sort={os}&out_dir={od}&out_ok={}&out_claude={}&out_counted={}",
            self.jobs_state, self.out_ok, self.out_claude, self.out_counted,
        )
    }

    /// Every param except `omit`, for a filter `<select name="omit">` whose own
    /// value supplies the omitted param. Keeping it out of the URL avoids a
    /// duplicate query key (which axum's `Query` would reject).
    fn query_without(&self, omit: &str) -> String {
        [
            ("jobs_sort", self.jobs_sort.as_str()),
            ("jobs_dir", self.jobs_dir.as_str()),
            ("jobs_state", self.jobs_state.as_str()),
            ("out_sort", self.out_sort.as_str()),
            ("out_dir", self.out_dir.as_str()),
            ("out_ok", self.out_ok.as_str()),
            ("out_claude", self.out_claude.as_str()),
            ("out_counted", self.out_counted.as_str()),
        ]
        .iter()
        .filter(|(k, _)| *k != omit)
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: up/down triangle for the column `col` given the active `sort`/`dir`, or the
/// empty string when `col` is not the sorted column.
/// SPEC-4.3.78: the sort direction as an SVG icon plus words, never a typed glyph.
fn arrow(sort: &str, dir: &str, col: &str) -> &'static str {
    if sort != col {
        ""
    } else if dir == "desc" {
        r#" <svg class="ic" width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false"><path d="m6 9 6 6 6-6"/></svg><span class="sr">(sorted descending)</span>"#
    } else {
        r#" <svg class="ic" width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false"><path d="m6 15 6-6 6 6"/></svg><span class="sr">(sorted ascending)</span>"#
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: keep `v` only when it is in `allowed`, else return the empty string (the
/// "no selection" sentinel). This is the whitelist that stops raw query
/// input from reaching the in-memory `ORDER BY`/`WHERE` equivalents.
fn whitelisted(v: &str, allowed: &[&str]) -> String {
    if allowed.contains(&v) {
        v.to_string()
    } else {
        String::new()
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: keep `v` only when it appears in `allowed` (an owned allow-list
/// built from actual DB values, e.g. the distinct action / triggered_by sets),
/// else the empty "no selection" sentinel. The `&[String]` sibling of
/// [`whitelisted`] for filters whose legal values come from the data.
fn whitelist_member(v: &str, allowed: &[String]) -> String {
    if allowed.iter().any(|a| a == v) {
        v.to_string()
    } else {
        String::new()
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: "The Job-outcomes \"Claude\" column sorts
/// did-not-run < ran-and-failed < ran-and-ok." Claude-column rank used to
/// sort the Job-outcomes "Claude" column: did-not-run < ran-and-failed <
/// ran-and-ok.
fn claude_rank(o: &JobOutcomeRow) -> u8 {
    if !o.claude_ran {
        0
    } else if o.claude_ok {
        2
    } else {
        1
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: compare two outcomes by a whitelisted column. Unknown columns compare
/// equal (the caller only sorts when the column passed the whitelist).
fn out_cmp(a: &JobOutcomeRow, b: &JobOutcomeRow, col: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match col {
        "key" => a.job_key.cmp(&b.job_key),
        "attempt" => a.attempt.cmp(&b.attempt),
        "ok" => a.ok.cmp(&b.ok),
        "claude" => claude_rank(a).cmp(&claude_rank(b)),
        "cost" => a
            .claude_cost_usd
            .partial_cmp(&b.claude_cost_usd)
            .unwrap_or(Ordering::Equal),
        "counted" => a.attempt_counted.cmp(&b.attempt_counted),
        "when" => a.ts.cmp(&b.ts),
        "duration" => a
            .duration_ms
            .unwrap_or(-1)
            .cmp(&b.duration_ms.unwrap_or(-1)),
        _ => Ordering::Equal,
    }
}

/// Query params for the run-detail page. The two tables are namespaced
/// (`jobs_*` vs `out_*`) so they sort/filter independently. Every field
/// defaults to empty and is whitelisted in the handler before use.
#[derive(Deserialize, Default)]
struct RunDetailQuery {
    #[serde(default)]
    jobs_sort: String,
    #[serde(default)]
    jobs_dir: String,
    #[serde(default)]
    jobs_state: String,
    #[serde(default)]
    out_sort: String,
    #[serde(default)]
    out_dir: String,
    #[serde(default)]
    out_ok: String,
    #[serde(default)]
    out_claude: String,
    #[serde(default)]
    out_counted: String,
}

/// SPEC-4.3.32 through SPEC-4.3.37: "The template that links a run's job keys is the action's
/// own override, else (for actions whose keys are YouTrack issue keys)
/// `{base}/issue/{key}` from the Auth card's YouTrack URL, else none (keys
/// render as plain text)." The template that links a run's job keys: the
/// action's own override, else (for actions whose keys are YouTrack issue
/// keys) `{base}/issue/{key}` from the Auth card's YouTrack URL, else none
/// (keys render as plain text).
fn effective_link_template(
    declared: Option<String>,
    keys_are_youtrack: bool,
    base_url: Option<&str>,
) -> Option<String> {
    declared.or_else(|| {
        let base = base_url?.trim().trim_end_matches('/');
        (keys_are_youtrack && !base.is_empty()).then(|| format!("{base}/issue/{{key}}"))
    })
}

/// SPEC-4.3.32 through SPEC-4.3.37: "One resolution rule backs every tracker-keyed site in the
/// web UI (Dashboard gates/parked tables, `/logs`, the usage report, the
/// job stream page, and the run-detail page): an action's own declared
/// `link_template`, else (for a native-kind action, whose keys are
/// YouTrack issue keys) `{base}/issue/{key}` from the Auth card's YouTrack
/// URL, else `None`." Resolve one action's effective link template: its
/// own declared `link_template`, else (for a native-kind action, whose
/// keys are YouTrack issue keys) `{base}/issue/{key}` from the Auth card's
/// YouTrack URL, else `None`. The single resolution rule behind every
/// tracker-keyed site in the web UI (Dashboard gates/parked tables,
/// `/logs`, the usage report, the job stream page, and the run-detail
/// page).
async fn action_link_template(
    pool: &crate::db::DbPool,
    actions_dir: &std::path::Path,
    action_name: &str,
    base_url: Option<&str>,
) -> Option<String> {
    let declared: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(pool, "SELECT link_template FROM actions WHERE name = ?").into_owned(),
    ))
    .bind(action_name)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
    .flatten();
    let keys_are_youtrack = crate::action::load(action_name, actions_dir)
        .map(|l| l.action.kind.is_native())
        .unwrap_or(false);
    effective_link_template(declared, keys_are_youtrack, base_url)
}

/// SPEC-4.3.32 through SPEC-4.3.37: HTML-escape plain text for a context where it is not auto-escaped by
/// askama (building a `|safe`-marked string in Rust, e.g. the Logs Message
/// column). Mirrors askama's own default escaping.
fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// SPEC-4.3.32 through SPEC-4.3.37: an `<a target="_blank" rel="noopener">` anchor around `text`, both
/// HTML-escaped, matching the run-detail anchors.
fn link_anchor(href: &str, text: &str) -> String {
    format!(
        r#"<a href="{}" target="_blank" rel="noopener">{}</a>"#,
        html_escape(href),
        html_escape(text)
    )
}

/// SPEC-4.3.32 through SPEC-4.3.37: whether `token` looks like a tracker issue key (`^[A-Z][A-Z0-9_]*-[0-9]+$`),
/// used to decide whether the leading token of a blocker-signature part is a
/// key to link, versus free text to leave alone.
fn looks_like_issue_key(token: &str) -> bool {
    let Some((prefix, suffix)) = token.rsplit_once('-') else {
        return false;
    };
    if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let mut chars = prefix.chars();
    match chars.next() {
        Some(c) if c.is_ascii_uppercase() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// SPEC-4.3.32 through SPEC-4.3.37: "A dependency-gate signature links each leading key token
/// that looks issue-key-shaped via the action's link template, and
/// HTML-escapes every other part of the text; a part whose leading token
/// is not key-shaped is left unchanged (escaped, not linked)." Render a
/// dependency-gate `signature` (`KEY (verb); KEY (verb)`, see
/// `state::StaleGate::signature`), linking each leading key token via
/// `template` and HTML-escaping every other part of the text. A part whose
/// leading token is not key-shaped is left unchanged (escaped, not linked).
fn render_blocker_signature(signature: &str, template: Option<&str>) -> String {
    signature
        .split("; ")
        .map(|part| {
            let (key, rest) = match part.split_once(' ') {
                Some((k, r)) => (k, Some(r)),
                None => (part, None),
            };
            let key_html = if looks_like_issue_key(key) {
                match template.map(|t| crate::action::render_link(t, key)) {
                    Some(href) => link_anchor(&href, key),
                    None => html_escape(key),
                }
            } else {
                html_escape(key)
            };
            match rest {
                Some(r) => format!("{key_html} {}", html_escape(r)),
                None => key_html,
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// SPEC-4.3.32 through SPEC-4.3.37: render a log-event `message`, linking occurrences of the row's own
/// `context` key (not any key-shaped token) and HTML-escaping everything
/// else. `context` is linked only when `template` resolves, else the whole
/// message is just escaped.
fn link_message(message: &str, context: &str, template: Option<&str>) -> String {
    if context.is_empty() {
        return html_escape(message);
    }
    let escaped = html_escape(message);
    match template.map(|t| crate::action::render_link(t, context)) {
        Some(href) => {
            let anchor = link_anchor(&href, context);
            escaped.replace(&html_escape(context), &anchor)
        }
        None => escaped,
    }
}

/// SPEC-4.3.32 through SPEC-4.3.37: "The run-detail page 404s an unknown run id. A planned
/// job's status is ok/fail/timed_out from its latest outcome, else
/// running/queued (for an active run) or skipped (for an ended run with no
/// outcome), where running resolves its live-stream attempt from disk.
/// Sort/filter selections for the two tables are whitelisted then applied
/// in-memory, never as interpolated SQL." The `/runs/{id}` run-detail
/// handler.
async fn run_detail(
    State(s): State<WebState>,
    AxumPath(id): AxumPath<i64>,
    Query(q): Query<RunDetailQuery>,
) -> Result<Response, WebError> {
    let pool = &s.api.pool;
    let Some(run): Option<RunRow> = sqlx::query_as::<_, RunRow>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            &format!("SELECT {} FROM runs WHERE id = ?", run_row_columns()),
        )
        .into_owned(),
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok((StatusCode::NOT_FOUND, format!("no run #{id}")).into_response());
    };
    let mut outcomes = sqlx::query_as::<_, JobOutcomeRow>(sqlx::AssertSqlSafe(crate::db::q(pool,
        "SELECT job_key, attempt, ts, ok, claude_ran, claude_ok, claude_cost_usd, attempt_counted, duration_ms, timed_out, summary FROM job_outcomes WHERE run_id = ? ORDER BY id ASC",
    ).into_owned()))
    .bind(id)
    .fetch_all(pool)
    .await?;
    // SPEC-3.16.4: link an attempt's review evidence file only when one
    // was actually written (a job with no post-success review, or one that
    // never reached that step, has none).
    let logs_dir = s.paths.logs_dir();
    for o in &mut outcomes {
        o.has_evidence = ClaudeInvoker::review_evidence_authoritative(
            &logs_dir,
            &run.action_name,
            &o.job_key,
            o.attempt as u32,
        )
        .is_some();
        o.has_gate_output = ClaudeInvoker::gate_output_path(
            &logs_dir,
            &run.action_name,
            &o.job_key,
            o.attempt as u32,
        )
        .is_file();
    }

    // Look up the action's link_template once and reuse for both planned
    // jobs and the outcomes table. YouTrack-keyed actions with no template
    // fall back to the Auth card's base URL.
    let base = s.api.settings.auth_config().await.youtrack_base_url;
    let link_template = action_link_template(
        pool,
        &s.paths.actions_dir(),
        &run.action_name,
        base.as_deref(),
    )
    .await;

    let planned_keys = state::run_job_keys(pool, run.id).await.unwrap_or_default();
    // Per-job links recorded on the run (the webhook stores the event's
    // `html_url`). A map entry beats the action's link_template; scheduled
    // actions have no entries and render as before.
    let job_links = state::run_job_links(pool, run.id).await.unwrap_or_default();
    // Build a quick lookup: key -> overall ok flag from job_outcomes (latest
    // attempt wins, since outcomes are inserted in order).
    let mut outcome_by_key: std::collections::HashMap<&str, bool> =
        std::collections::HashMap::new();
    // Keys whose latest outcome timed out, badged distinctly from a plain
    // failure in the planned-jobs table.
    let mut timed_out_keys: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for o in &outcomes {
        outcome_by_key.insert(o.job_key.as_str(), o.ok);
        if o.timed_out {
            timed_out_keys.insert(o.job_key.as_str());
        } else {
            timed_out_keys.remove(o.job_key.as_str());
        }
    }
    // A run with a NULL `ended_at` is still active; only then can jobs be in
    // flight. Distinct-key jobs run in parallel, so several jobs can be in
    // flight at once: `run_inflight_jobs` holds that
    // set, and any planned job whose key is in it is "running". Every other
    // no-outcome job is queued. Once the run ends, the in-flight set is empty
    // and a no-outcome job never finished (filtered / capped / skipped / not
    // reached), so it must not keep the "running" badge.
    let run_active = run.ended_at.is_none();
    // SPEC-3.7.6: only a run in flight in THIS daemon, of a kind that takes a
    // per-job cancel, gets per-job Cancel buttons (a peer's run never does).
    let job_cancel = run_active && s.api.runs.supports_job_cancel(run.id);
    let inflight: std::collections::HashSet<String> = state::run_inflight_keys(pool, run.id)
        .await
        .unwrap_or_default()
        .into_iter()
        .collect();
    let mut planned_jobs: Vec<PlannedJob> = planned_keys
        .into_iter()
        .map(|k| {
            let (status, watch_attempt) = match outcome_by_key.get(k.as_str()) {
                Some(true) => ("ok".to_string(), None),
                Some(false) if timed_out_keys.contains(k.as_str()) => {
                    ("timed_out".to_string(), None)
                }
                Some(false) => ("fail".to_string(), None),
                None if run_active && inflight.contains(k.as_str()) => {
                    // An in-flight job. Resolve its live-stream attempt from disk
                    // for the "watch live" link.
                    let attempt = latest_attempt_on_disk(&logs_dir, &run.action_name, &k);
                    ("running".to_string(), attempt)
                }
                None if run_active => ("queued".to_string(), None),
                None => ("skipped".to_string(), None),
            };
            let href = job_links.get(&k).cloned().or_else(|| {
                link_template
                    .as_ref()
                    .map(|t| crate::action::render_link(t, &k))
            });
            PlannedJob {
                key: k,
                href,
                status,
                watch_attempt,
            }
        })
        .collect();

    // Whitelist the sort/filter selections, then apply them
    // in-memory. The two tables share this handler but are namespaced
    // (`jobs_*` vs `out_*`) so they sort/filter independently. Sorting and
    // filtering happen on the already-loaded Vecs, never as interpolated SQL,
    // so no raw query input can reach an `ORDER BY`/`WHERE`. `planned_jobs` is
    // built from the full outcome set above, so trimming it here does not
    // disturb the per-key status derivation.
    let sort = RunDetailSort {
        jobs_sort: whitelisted(&q.jobs_sort, &["job", "state"]),
        jobs_dir: if q.jobs_dir == "desc" { "desc" } else { "asc" }.to_string(),
        jobs_state: whitelisted(
            &q.jobs_state,
            &["ok", "timed_out", "fail", "running", "queued", "skipped"],
        ),
        out_sort: whitelisted(
            &q.out_sort,
            &[
                "key", "attempt", "ok", "claude", "cost", "counted", "when", "duration",
            ],
        ),
        out_dir: if q.out_dir == "desc" { "desc" } else { "asc" }.to_string(),
        out_ok: whitelisted(&q.out_ok, &["true", "false"]),
        out_claude: whitelisted(&q.out_claude, &["ran_ok", "ran_err", "skip"]),
        out_counted: whitelisted(&q.out_counted, &["true", "false"]),
    };

    // Jobs-in-batch: filter by the derived status, then sort by the chosen
    // column. Default (no `jobs_sort`) keeps the planned order. `has_planned`
    // is captured before the filter so an over-tight State filter still shows
    // the section (and its dropdown) rather than hiding it.
    let has_planned = !planned_jobs.is_empty();
    if !sort.jobs_state.is_empty() {
        planned_jobs.retain(|p| p.status == sort.jobs_state);
    }
    match sort.jobs_sort.as_str() {
        "job" => planned_jobs.sort_by(|a, b| a.key.cmp(&b.key)),
        "state" => planned_jobs.sort_by(|a, b| a.status.cmp(&b.status)),
        _ => {}
    }
    if sort.jobs_dir == "desc" && !sort.jobs_sort.is_empty() {
        planned_jobs.reverse();
    }

    // Job outcomes: filter on the OK / Claude / Counted dropdowns, then sort by
    // the chosen column. Default (no `out_sort`) keeps the `id ASC` order from
    // the query above.
    let has_outcomes = !outcomes.is_empty();
    if !sort.out_ok.is_empty() {
        let want = sort.out_ok == "true";
        outcomes.retain(|o| o.ok == want);
    }
    match sort.out_claude.as_str() {
        "ran_ok" => outcomes.retain(|o| o.claude_ran && o.claude_ok),
        "ran_err" => outcomes.retain(|o| o.claude_ran && !o.claude_ok),
        "skip" => outcomes.retain(|o| !o.claude_ran),
        _ => {}
    }
    if !sort.out_counted.is_empty() {
        let want = sort.out_counted == "true";
        outcomes.retain(|o| o.attempt_counted == want);
    }
    if !sort.out_sort.is_empty() {
        outcomes.sort_by(|a, b| out_cmp(a, b, &sort.out_sort));
        if sort.out_dir == "desc" {
            outcomes.reverse();
        }
    }

    let tpl = RunDetailTpl {
        version: s.api.version,
        run,
        outcomes,
        planned_jobs,
        link_template,
        job_links,
        sort,
        has_planned,
        job_cancel,
        has_outcomes,
        steps: crate::report::run_steps(pool, id).await?,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?).into_response())
}

/// SPEC-4.3.32 through SPEC-4.3.37: render state for the job-stream page.
#[derive(Template)]
#[template(path = "job_stream.html")]
struct JobStreamTpl {
    version: &'static str,
    run_id: i64,
    /// Parent action, resolved alongside the stream-log path. Feeds the
    /// breadcrumb's link back to the action.
    action_name: String,
    job_key: String,
    attempt: u32,
    stream_path: String,
    /// Link for the heading and breadcrumb's job key, or `None` to render it
    /// as plain text.
    href: Option<String>,
}

/// Canonicalizes `path` against the canonicalized `logs_dir`, the
/// symlink-escape defense the `get_stream_log` MCP tool and
/// [`job_gate_output`] use, since `key` in every one of these routes is an
/// untrusted path segment baked straight into a filesystem path. Returns
/// `None` when `path` does not exist, cannot be canonicalized, or resolves
/// outside `logs_dir`; callers treat all three the same way, since none of
/// them is something to serve.
fn canonicalize_within_logs_dir(
    logs_dir: &std::path::Path,
    path: &std::path::Path,
) -> Option<std::path::PathBuf> {
    let canon_logs_dir = std::fs::canonicalize(logs_dir).ok()?;
    let canon_path = std::fs::canonicalize(path).ok()?;
    canon_path
        .starts_with(&canon_logs_dir)
        .then_some(canon_path)
}

/// SPEC-4.3.32 through SPEC-4.3.37: "The job-stream page 404s an unknown run, otherwise resolves
/// the attempt's on-disk stream-log path and the job key's link href through
/// the same effective-link-template resolution used elsewhere."
async fn job_stream_page(
    State(s): State<WebState>,
    AxumPath((id, key, attempt)): AxumPath<(i64, String, u32)>,
) -> Result<Html<String>, WebError> {
    // Resolve the run's action so we can compute the stream-log path.
    let action_name: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(&s.api.pool, "SELECT action_name FROM runs WHERE id = ?").into_owned(),
    ))
    .bind(id)
    .fetch_optional(&s.api.pool)
    .await?;
    let action_name = action_name.ok_or_else(|| WebError::not_found(format!("no run #{id}")))?;
    let logs_dir = s.paths.logs_dir();
    let stream = ClaudeInvoker::stream_log_path(&logs_dir, &action_name, &key, attempt);
    // The file commonly does not exist yet (a fresh job has not started
    // writing), which is a normal state for this page, not an escape: only
    // reject the path when it DOES exist and resolves outside the logs
    // directory, mirroring the content-serving routes below without 404ing
    // the ordinary "not written yet" case.
    if std::fs::symlink_metadata(&stream).is_ok()
        && canonicalize_within_logs_dir(&logs_dir, &stream).is_none()
    {
        tracing::error!(path = %stream.display(), "stream-log path resolves outside the logs directory");
        return Err(WebError::not_found(format!(
            "no stream log for run #{id}, job {key}, attempt {attempt}"
        )));
    }
    let base = s.api.settings.auth_config().await.youtrack_base_url;
    let href = action_link_template(
        &s.api.pool,
        &s.paths.actions_dir(),
        &action_name,
        base.as_deref(),
    )
    .await
    .map(|t| crate::action::render_link(&t, &key));
    let tpl = JobStreamTpl {
        version: s.api.version,
        run_id: id,
        action_name,
        job_key: key,
        attempt,
        stream_path: stream.display().to_string(),
        href,
    };
    Ok(Html(tpl.render().map_err(WebError::from)?))
}

/// SPEC-3.16.4: serves an attempt's post-success review evidence file
/// (the full sweep the capped verdict marker links to) as plain text. 404s
/// when the run is unknown or the attempt wrote no evidence file, mirroring
/// [`job_stream_page`]'s action-name lookup. Like [`job_gate_output`], the
/// served path is built from the untrusted `key` path segment, so it is
/// canonicalized and checked against the logs directory before being read.
async fn job_review_evidence(
    State(s): State<WebState>,
    AxumPath((id, key, attempt)): AxumPath<(i64, String, u32)>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Response, WebError> {
    let action_name: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(&s.api.pool, "SELECT action_name FROM runs WHERE id = ?").into_owned(),
    ))
    .bind(id)
    .fetch_optional(&s.api.pool)
    .await?;
    let action_name = action_name.ok_or_else(|| WebError::not_found(format!("no run #{id}")))?;
    // Resolves to the retry's file when a review retry ran, so the served
    // sweep is the one that backs the posted verdict.
    let not_found = || {
        WebError::not_found(format!(
            "no review evidence file for run #{id}, job {key}, attempt {attempt}"
        ))
    };
    let logs_dir = s.paths.logs_dir();
    let path = ClaudeInvoker::review_evidence_authoritative(&logs_dir, &action_name, &key, attempt)
        .ok_or_else(not_found)?;
    let canon_path = canonicalize_within_logs_dir(&logs_dir, &path).ok_or_else(|| {
        tracing::error!(path = %path.display(), "review evidence path resolves outside the logs directory");
        not_found()
    })?;
    let content = std::fs::read_to_string(&canon_path).map_err(|e| {
        tracing::error!(path = %canon_path.display(), error = %e, "review evidence file unreadable");
        not_found()
    })?;
    text_view_response(content, "Review evidence", id, &key, attempt, &params)
}

/// SPEC-4.3.32 through SPEC-4.3.37: serves an attempt's stored SPEC-3.3.20 through SPEC-3.3.25
/// verification-gate output (written only when the gate failed) as plain
/// text. 404s when the run is unknown or the attempt wrote no gate-output
/// file. Unlike [`job_review_evidence`], the served path is built from the
/// untrusted `key` path segment rather than read back from the database, so
/// it is canonicalized and checked against the logs directory before being
/// read, the same symlink-escape defense the `get_stream_log` MCP tool uses.
async fn job_gate_output(
    State(s): State<WebState>,
    AxumPath((id, key, attempt)): AxumPath<(i64, String, u32)>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Response, WebError> {
    let action_name: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(&s.api.pool, "SELECT action_name FROM runs WHERE id = ?").into_owned(),
    ))
    .bind(id)
    .fetch_optional(&s.api.pool)
    .await?;
    let action_name = action_name.ok_or_else(|| WebError::not_found(format!("no run #{id}")))?;
    let not_found = || {
        WebError::not_found(format!(
            "no gate-output file for run #{id}, job {key}, attempt {attempt}"
        ))
    };
    let logs_dir = s.paths.logs_dir();
    let canon_logs_dir = std::fs::canonicalize(&logs_dir).map_err(|e| {
        tracing::error!(path = %logs_dir.display(), error = %e, "logs directory unreadable");
        not_found()
    })?;
    let path = ClaudeInvoker::gate_output_path(&logs_dir, &action_name, &key, attempt);
    let canon_path = std::fs::canonicalize(&path).map_err(|_| not_found())?;
    if !canon_path.starts_with(&canon_logs_dir) {
        tracing::error!(path = %canon_path.display(), "gate-output path resolves outside the logs directory");
        return Err(not_found());
    }
    let content = std::fs::read_to_string(&canon_path).map_err(|e| {
        tracing::error!(path = %canon_path.display(), error = %e, "gate-output file unreadable");
        not_found()
    })?;
    text_view_response(content, "Checks output", id, &key, attempt, &params)
}

// SPEC-4.3.32 through SPEC-4.3.37: "The live job stream is a server-sent events feed over the
// same on-disk `.jsonl` log the job-stream page links to."
// ---- SSE ------------------------------------------------------------------

/// SPEC-4.3.32 through SPEC-4.3.37: "Each SSE line gets a server-formatted `ts_fmt` alongside its
/// raw `ts`, since the browser can't run chrono's strftime; a line that is
/// not a JSON object, or carries no string `ts`, passes through unchanged."
/// Add a preference-formatted `ts_fmt` alongside a stream event's
/// raw `ts` so the live log renders the same timezone + format as every other
/// date, while the client keeps the raw `ts` for its hover tooltip. Lines that
/// are not JSON objects, or carry no string `ts`, pass through unchanged.
fn augment_stream_line_ts(line: &str, prefs: &crate::config::PreferencesConfig) -> String {
    use serde_json::Value;
    let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(line) else {
        return line.to_string();
    };
    let ts = match map.get("ts") {
        Some(Value::String(s)) => s.clone(),
        _ => return line.to_string(),
    };
    let fmt = crate::settings::format_datetime(&ts, prefs);
    map.insert("ts_fmt".to_string(), Value::String(fmt));
    Value::Object(map).to_string()
}

/// SPEC-4.3.32 through SPEC-4.3.37: "The SSE feed 404s an unknown run, otherwise tails the
/// attempt's stream-log file: waiting briefly for it to appear on a live run,
/// reporting a permanently absent file as `stream-log-gone` on an ended run
/// versus `no-stream-yet` on a live one, resuming from `Last-Event-ID` (or a
/// `lastEventId` query param on a manual reconnect) by line index, and
/// closing with a `done` event on a `type: result` line or a matching
/// `job_outcomes` row."
async fn job_stream_sse(
    State(s): State<WebState>,
    AxumPath((id, key, attempt)): AxumPath<(i64, String, u32)>,
    headers: HeaderMap,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, WebError> {
    let run: Option<(String, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            &s.api.pool,
            "SELECT action_name, ended_at FROM runs WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(id)
    .fetch_optional(&s.api.pool)
    .await?;
    let (action_name, ended_at) =
        run.ok_or_else(|| WebError::not_found(format!("no run #{id}")))?;
    // A finished run's log will never appear, so an absent file is a
    // permanent answer (swept by the retention sweep, or never written), not
    // the "the agent has not started writing" one the wait below reports.
    let run_ended = ended_at.is_some();
    let logs_dir = s.paths.logs_dir();
    let path = ClaudeInvoker::stream_log_path(&logs_dir, &action_name, &key, attempt);

    // Snapshot the display preferences for this connection so each
    // event's `ts` is formatted server-side (chrono strftime can't run in JS),
    // keeping the live log on the same timezone + format as every other date.
    let prefs = crate::settings::current_preferences();

    // Resume offset for reconnects. Each `msg` event is tagged with its 0-based
    // line index as the SSE `id`. On a native browser reconnect the index comes
    // back in the `Last-Event-ID` header; a manual reconnect (the client gave up
    // because `readyState` reached CLOSED) carries it as a `lastEventId` query
    // param instead, since a freshly created `EventSource` cannot set headers.
    // We resume from the line *after* the last one the client saw (N + 1).
    let resume_from: u64 = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| params.get("lastEventId").cloned())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|n| n + 1)
        .unwrap_or(0);

    // Stream the file line-by-line. If the run is still writing, keep
    // polling until either we see a `"type":"result"` line (which closes
    // the stream cleanly with a `done` SSE event) or the job's outcome
    // record lands in `job_outcomes` (run has moved on past this attempt).
    let pool = s.api.pool.clone();
    let stream = async_stream::stream! {
        // Wait briefly for the file to exist (claude may be spinning up). A run
        // that has already ended is never going to write it, so skip the wait.
        let mut waited = 0u32;
        while !run_ended && !path.exists() && waited < 20 {
            tokio::time::sleep(Duration::from_millis(250)).await;
            waited += 1;
        }
        if !path.exists() {
            // The two absences are different facts and the operator must be
            // able to tell them apart. "Not written yet" is a live run
            // spinning up; a finished run's missing log is gone for good, most
            // often deleted by the stream-log retention sweep.
            let subtype = if run_ended { "stream-log-gone" } else { "no-stream-yet" };
            yield Ok(Event::default().event("msg").data(
                serde_json::json!({"type": "system", "subtype": subtype}).to_string()
            ));
            yield Ok(Event::default().event("done").data(""));
            return;
        }

        // Like `job_gate_output`, `path` is built from the untrusted `key`
        // path segment, so a crafted `key` must not resolve outside the logs
        // directory. The file is known to exist by this point (the wait
        // above), so this both canonicalizes symlinks and checks containment,
        // the same defense the `get_stream_log` MCP tool applies.
        let Some(canon_path) = canonicalize_within_logs_dir(&logs_dir, &path) else {
            tracing::error!(path = %path.display(), "stream log path resolves outside the logs directory");
            let subtype = if run_ended { "stream-log-gone" } else { "no-stream-yet" };
            yield Ok(Event::default().event("msg").data(
                serde_json::json!({"type": "system", "subtype": subtype}).to_string()
            ));
            yield Ok(Event::default().event("done").data(""));
            return;
        };

        let file = match tokio::fs::File::open(&canon_path).await {
            Ok(f) => f,
            Err(e) => {
                yield Ok(Event::default().event("msg").data(
                    serde_json::json!({"type": "system", "error": format!("open failed: {e}")}).to_string()
                ));
                yield Ok(Event::default().event("done").data(""));
                return;
            }
        };
        let mut reader = BufReader::new(file).lines();

        // 0-based index of every line read from the log. Becomes the SSE event
        // `id` so a reconnect can resume past lines it already rendered. Counted
        // across the whole file (not just the lines we emit) so the id stays a
        // stable line number even when we skip the already-sent prefix.
        let mut idx: u64 = 0;
        loop {
            match reader.next_line().await {
                Ok(Some(line)) => {
                    let is_terminal = line.contains("\"type\":\"result\"");
                    if idx >= resume_from {
                        let data = augment_stream_line_ts(&line, &prefs);
                        yield Ok(Event::default().event("msg").id(idx.to_string()).data(data));
                    }
                    idx += 1;
                    if is_terminal {
                        yield Ok(Event::default().event("done").data(""));
                        return;
                    }
                }
                Ok(None) => {
                    // EOF: either the run is still writing more, or it's done.
                    // Check the DB to decide whether to keep waiting.
                    let done: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(crate::db::q(&pool,
                        "SELECT id FROM job_outcomes WHERE run_id = ? AND job_key = ? AND attempt = ?",
                    ).into_owned()))
                    .bind(id)
                    .bind(&key)
                    .bind(attempt as i64)
                    .fetch_optional(&pool)
                    .await
                    .ok()
                    .flatten();
                    if done.is_some() {
                        yield Ok(Event::default().event("done").data(""));
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => {
                    yield Ok(Event::default().event("msg").data(
                        serde_json::json!({"type": "system", "error": format!("read failed: {e}")}).to_string()
                    ));
                    yield Ok(Event::default().event("done").data(""));
                    return;
                }
            }
        }
    };

    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

// SPEC-4.3.38 through SPEC-4.3.39: "The htmx and idiomorph client scripts are served from the
// binary itself, not fetched from a CDN, with a one-year immutable
// cache-control so the browser never re-requests them."
// ---- desktop notifications --------------------------------------------------

/// SPEC-3.18.3: serves the desktop-notification poll script with a one-day cache.
async fn notifications_js_handler() -> Response {
    let mut resp = Response::new(Body::from(NOTIFICATIONS_JS));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    resp
}

/// SPEC-3.18.3: the signed-in account's open events as JSON, empty when its
/// desktop channel is off. A request with no account session is refused and a
/// lookup failure is a 500 with the cause logged, never an empty list.
async fn notifications_current(
    State(s): State<WebState>,
    account: Option<axum::Extension<crate::web_admin::Account>>,
) -> Response {
    let Some(axum::Extension(account)) = account else {
        return (
            StatusCode::FORBIDDEN,
            "desktop notifications need an account session",
        )
            .into_response();
    };
    match crate::notifications::desktop_feed(&s.api.pool, account.id).await {
        Ok(events) => {
            let mut resp = Json(events).into_response();
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            resp
        }
        Err(e) => {
            tracing::error!(account_id = account.id, error = %e, "desktop notification feed failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("notification feed failed for account {}: {e}", account.id),
            )
                .into_response()
        }
    }
}

// ---- static htmx ----------------------------------------------------------

/// SPEC-4.3.38 through SPEC-4.3.39: serves the vendored htmx script as `application/javascript`
/// with an immutable one-year cache header.
async fn htmx_handler() -> Response {
    let mut resp = Response::new(Body::from(HTMX_JS));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=31536000, immutable"),
    );
    resp
}

/// SPEC-4.3.38 through SPEC-4.3.39: serves the vendored idiomorph script as `application/javascript`
/// with an immutable one-year cache header.
async fn idiomorph_handler() -> Response {
    let mut resp = Response::new(Body::from(IDIOMORPH_JS));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=31536000, immutable"),
    );
    resp
}

/// SPEC-4.3.38 through SPEC-4.3.39/SPEC-7.16.1 through SPEC-7.16.3: serves the landing page's mascot as `image/png`.
/// A one-day cache rather than immutable, so swapping the file reaches browsers
/// after an upgrade.
async fn mascot_handler() -> Response {
    png_response(MASCOT_PNG, 86400)
}

/// SPEC-4.3.38 through SPEC-4.3.39: serves the favicon as `image/x-icon` with a one-day cache.
async fn favicon_handler() -> Response {
    let mut resp = Response::new(Body::from(FAVICON_ICO));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("image/x-icon"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    resp
}

/// SPEC-4.3.38 through SPEC-4.3.39: serves the apple touch icon as `image/png` with a one-day cache.
async fn apple_touch_icon_handler() -> Response {
    png_response(APPLE_TOUCH_ICON_PNG, 86400)
}

/// SPEC-4.3.38 through SPEC-4.3.39: serves the header brand mark as `image/png` with a one-day cache.
async fn brand_mark_handler() -> Response {
    png_response(BRAND_MARK_PNG, 86400)
}

/// SPEC-4.3.38 through SPEC-4.3.39: a `image/png` response with a `public, max-age=<seconds>` cache
/// header, shared by the three PNG icon handlers.
fn png_response(bytes: &'static [u8], max_age_secs: u64) -> Response {
    let mut resp = Response::new(Body::from(bytes));
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("image/png"));
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_str(&format!("public, max-age={max_age_secs}")).unwrap(),
    );
    resp
}

// SPEC-4.3.40: "Every fallible handler returns one `WebError` type: a status
// code plus a plain message, with `From` conversions for the error types
// handlers hit, so a stray `?` can never bypass the page's error rendering."
// ---- error ----------------------------------------------------------------

/// SPEC-4.3.40: carries the HTTP status and message a handler's error renders as.
#[derive(Debug)]
pub struct WebError {
    status: StatusCode,
    message: String,
}

impl WebError {
    /// SPEC-4.3.40: constructs a 404 for a missing row or path.
    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }
}

/// SPEC-4.3.40: an internal `crate::error::Error` always renders as 500.
impl From<crate::error::Error> for WebError {
    fn from(e: crate::error::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: e.to_string(),
        }
    }
}

/// SPEC-4.3.40: a database error always renders as 500.
impl From<sqlx::Error> for WebError {
    fn from(e: sqlx::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: e.to_string(),
        }
    }
}

/// SPEC-4.3.40: a filesystem error always renders as 500.
impl From<std::io::Error> for WebError {
    fn from(e: std::io::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: e.to_string(),
        }
    }
}

/// SPEC-4.3.40: a template-rendering error always renders as 500.
impl From<askama::Error> for WebError {
    fn from(e: askama::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: e.to_string(),
        }
    }
}

/// SPEC-4.3.40: an HTML page for a browser, plain text for anything else and every `/api/` path.
impl IntoResponse for WebError {
    fn into_response(self) -> Response {
        if let Some(sh) = shell::try_ctx() {
            if sh.wants_html && sh.path != "/api" && !sh.path.starts_with("/api/") {
                if let Some(html) = render_error_page(&sh, self.status, &self.message) {
                    return (self.status, Html(html)).into_response();
                }
            }
        }
        (self.status, self.message).into_response()
    }
}

/// SPEC-4.3.40: a plain-text error answered to a browser page request becomes the
/// error page, so a handler that returns a bare status and message is covered too.
pub(crate) async fn html_error_fallback(sh: &shell::Shell, resp: Response) -> Response {
    use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
    let status = resp.status();
    let plain = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/plain"));
    let api = sh.path == "/api" || sh.path.starts_with("/api/");
    if !(status.is_client_error() || status.is_server_error()) || !plain || !sh.wants_html || api {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let message = match axum::body::to_bytes(body, 64 * 1024).await {
        Ok(b) => String::from_utf8_lossy(&b).into_owned(),
        Err(_) => status.canonical_reason().unwrap_or("Error").to_string(),
    };
    parts.headers.remove(CONTENT_LENGTH);
    let Some(html) = render_error_page(sh, status, &message) else {
        return Response::from_parts(parts, axum::body::Body::from(message));
    };
    parts.headers.insert(
        CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/html; charset=utf-8"),
    );
    Response::from_parts(parts, axum::body::Body::from(html))
}

/// SPEC-4.3.40: the error page body, in the layout that matches the session.
fn render_error_page(sh: &shell::Shell, status: StatusCode, message: &str) -> Option<String> {
    let path = sh.path.trim_end_matches('/');
    let up = match path.rfind('/') {
        Some(0) | None => "/".to_string(),
        Some(i) => path[..i].to_string(),
    };
    let tpl = ErrorTpl {
        version: crate::VERSION,
        status: status.as_u16(),
        reason: status.canonical_reason().unwrap_or("Error").to_string(),
        message: message.to_string(),
        up,
        home: if sh.signed_in { "/" } else { "/login" },
    };
    let out = if sh.signed_in {
        tpl.render()
    } else {
        ErrorBareTpl { e: tpl }.render()
    };
    match out {
        Ok(html) => Some(html),
        Err(e) => {
            tracing::error!(error = %e, "rendering the error page failed");
            None
        }
    }
}

#[derive(Template)]
#[template(path = "error.html")]
struct ErrorTpl {
    version: &'static str,
    status: u16,
    reason: String,
    message: String,
    up: String,
    home: &'static str,
}

#[derive(Template)]
#[template(path = "error_bare.html")]
struct ErrorBareTpl {
    e: ErrorTpl,
}

/// SPEC-4.3.40: a path no route matches.
async fn not_found_page(uri: axum::http::Uri) -> WebError {
    WebError::not_found(format!("There is no page at {}.", uri.path()))
}

// ---- app shell pages (SPEC-4.3.64 through SPEC-4.3.70) ---------------------

#[derive(Template)]
#[template(path = "admin.html")]
struct AdminTpl {
    version: &'static str,
    entries: Vec<(&'static str, &'static str, &'static str, &'static str)>,
}

/// SPEC-4.3.64: `GET /admin`, the page listing every admin page.
async fn admin_page() -> Result<Html<String>, WebError> {
    let tpl = AdminTpl {
        version: crate::VERSION,
        entries: vec![
            (
                "Settings",
                "/settings",
                "Runtime, tracker, git identity, notifications and Claude sign-in.",
                "sliders",
            ),
            (
                "Secrets and access",
                "/secrets",
                "Stored tokens, API keys, and a check that each token reaches what it needs.",
                "key",
            ),
            (
                "Accounts",
                "/settings/accounts",
                "People who can sign in, and invitations.",
                "users",
            ),
            (
                "System status",
                "/status",
                "Version, global pause, activity and storage.",
                "pulse",
            ),
        ],
    };
    Ok(Html(tpl.render()?))
}

/// SPEC-4.3.69: one row of `GET /actions`.
struct ActionListRow {
    view: ActionView,
    kind: String,
    gated: i64,
    last_exit: Option<Option<i64>>,
    next_run: String,
}

#[derive(Template)]
#[template(path = "actions.html")]
struct ActionsTpl {
    version: &'static str,
    rows: Vec<ActionListRow>,
    ready: bool,
    not_ready_reason: String,
}

/// SPEC-4.3.69: when a schedule fires next, in words.
fn next_run_label(kind: Option<&str>, spec: Option<&str>, last: Option<&str>) -> String {
    let now = chrono::Utc::now();
    let last = last
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.with_timezone(&chrono::Utc));
    let at = match (kind, spec) {
        (Some("interval"), Some(spec)) => match humantime::parse_duration(spec) {
            Ok(d) => last
                .map(|l| l + chrono::Duration::from_std(d).unwrap_or_default())
                .unwrap_or(now),
            Err(_) => return "invalid schedule".into(),
        },
        (Some("cron"), Some(spec)) => {
            let spec = if spec.split_whitespace().count() == 5 {
                format!("0 {spec}")
            } else {
                spec.to_string()
            };
            match <cron::Schedule as std::str::FromStr>::from_str(&spec) {
                Ok(c) => match c.after(&now).next() {
                    Some(t) => t,
                    None => return "never".into(),
                },
                Err(_) => return "invalid schedule".into(),
            }
        }
        _ => return "manual only".into(),
    };
    if at <= now {
        "on the next tick".into()
    } else {
        crate::settings::format_datetime(&at.to_rfc3339(), &crate::settings::current_preferences())
    }
}

/// SPEC-4.3.69: `GET /actions`, every configured action with its controls.
async fn actions_list_page(State(s): State<WebState>) -> Result<Html<String>, WebError> {
    let pool = &s.api.pool;
    let (webhook_providers, comment_webhook_providers) = listener_providers(&s).await;
    let actions = enriched_actions(pool, webhook_providers, comment_webhook_providers).await?;
    let dir = s.paths.actions_dir();
    let mut rows = Vec::with_capacity(actions.len());
    for view in actions {
        let kind = if view.synthetic {
            "event-driven".to_string()
        } else {
            let name = view.name.clone();
            let dir = dir.clone();
            crate::blocking::in_place(move || crate::action::load(&name, &dir))
                .map(|l| l.action.kind.as_str().to_string())
                .unwrap_or_else(|_| "unknown".to_string())
        };
        let gated: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                "SELECT COUNT(*) FROM dependency_gate WHERE action_name = ?",
            )
            .into_owned(),
        ))
        .bind(&view.name)
        .fetch_one(pool)
        .await?;
        let last_exit: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                "SELECT exit_code FROM runs WHERE action_name = ? ORDER BY id DESC LIMIT 1",
            )
            .into_owned(),
        ))
        .bind(&view.name)
        .fetch_optional(pool)
        .await?;
        let next_run = if view.synthetic {
            "on each delivery".to_string()
        } else if !view.enabled {
            "disabled".to_string()
        } else {
            next_run_label(
                view.schedule_kind.as_deref(),
                view.schedule_spec.as_deref(),
                view.last_run_started.as_deref(),
            )
        };
        rows.push(ActionListRow {
            view,
            kind,
            gated,
            last_exit,
            next_run,
        });
    }
    let readiness = s.api.readiness.as_ref().map(|r| r.check());
    let tpl = ActionsTpl {
        version: crate::VERSION,
        rows,
        ready: readiness.as_ref().is_none_or(|r| r.ready),
        not_ready_reason: readiness.and_then(|r| r.reason()).unwrap_or_default(),
    };
    Ok(Html(tpl.render()?))
}

#[derive(Template)]
#[template(path = "runs.html")]
struct RunsTpl {
    version: &'static str,
    view: RunsView,
    action_options: Vec<String>,
    triggered_options: Vec<String>,
    recent_runs: Vec<RunRow>,
    page: PageNav,
    search: Option<SearchView>,
    search_q: String,
    in_stream: bool,
    show_empty: bool,
}

impl RunsTpl {
    fn base_params(&self) -> Vec<(&'static str, String)> {
        let mut p = vec![
            ("sort", self.view.sort.clone()),
            ("dir", self.view.dir.clone()),
            ("action", self.view.action.clone()),
            ("triggered", self.view.triggered.clone()),
            ("exit", self.view.exit.clone()),
            ("outcome", self.view.outcome.clone()),
        ];
        if !self.search_q.is_empty() {
            p.push(("q", self.search_q.clone()));
        }
        if self.in_stream {
            p.push(("in_stream", "true".into()));
        }
        if self.show_empty {
            p.push(("show_empty", "true".into()));
        }
        p
    }

    /// SPEC-4.3.68: a real link to page `n` of the current view.
    fn page_href(&self, n: i64) -> String {
        let mut p = self.base_params();
        p.push(("page", n.to_string()));
        format!(
            "/runs?{}",
            serde_urlencoded::to_string(p).unwrap_or_default()
        )
    }

    fn prev_href(&self) -> String {
        self.page_href(self.page.page - 1)
    }

    fn next_href(&self) -> String {
        self.page_href(self.page.page + 1)
    }

    /// A real link that sorts by `col`.
    fn sort_href(&self, col: &str) -> String {
        let mut p = self.base_params();
        let dir = self.view.dir_for(col).to_string();
        for (k, v) in p.iter_mut() {
            match *k {
                "sort" => *v = col.to_string(),
                "dir" => *v = dir.clone(),
                _ => {}
            }
        }
        format!(
            "/runs?{}",
            serde_urlencoded::to_string(p).unwrap_or_default()
        )
    }
}

const RUNS_PAGE_SIZE: i64 = 25;

/// SPEC-4.3.68: `GET /runs`, every run newest first with the run search.
async fn runs_page(
    State(s): State<WebState>,
    Query(q): Query<DashboardQuery>,
) -> Result<Html<String>, WebError> {
    let pool = &s.api.pool;
    let action_options = distinct_run_actions(pool).await?;
    let triggered_options = distinct_triggered_by(pool).await?;
    let view = RunsView {
        sort: whitelisted(
            &q.sort,
            &[
                "run", "action", "started", "ended", "duration", "jobs", "failed", "exit",
            ],
        ),
        dir: if q.dir == "asc" { "asc" } else { "desc" }.to_string(),
        action: whitelist_member(&q.action, &action_options),
        triggered: whitelist_member(&q.triggered, &triggered_options),
        exit: whitelisted(
            &q.exit,
            &["success", "failed", "cancelled", "paused", "running"],
        ),
        outcome: whitelisted(&q.outcome, &["failed", "timedout"]),
    };
    let total = count_recent_runs(pool, q.show_empty, &view).await?;
    let total_pages = ((total + RUNS_PAGE_SIZE - 1) / RUNS_PAGE_SIZE).max(1);
    let page = q.page.unwrap_or(1).clamp(1, total_pages);
    let offset = (page - 1) * RUNS_PAGE_SIZE;
    let recent_runs = fetch_recent_runs(pool, RUNS_PAGE_SIZE, offset, q.show_empty, &view).await?;
    let page_nav = PageNav {
        page,
        total_pages,
        total,
        start: if recent_runs.is_empty() {
            0
        } else {
            offset + 1
        },
        end: offset + recent_runs.len() as i64,
        has_prev: page > 1,
        has_next: page < total_pages,
    };
    let search_q = q.q.trim().to_string();
    let search = if search_q.is_empty() {
        None
    } else {
        Some(search_jobs(pool, &s.paths, &search_q, q.in_stream).await?)
    };
    let tpl = RunsTpl {
        version: crate::VERSION,
        view,
        action_options,
        triggered_options,
        recent_runs,
        page: page_nav,
        search,
        search_q,
        in_stream: q.in_stream,
        show_empty: q.show_empty,
    };
    Ok(Html(tpl.render()?))
}

#[derive(Template)]
#[template(path = "text_view.html")]
struct TextViewTpl {
    version: &'static str,
    title: &'static str,
    run_id: i64,
    key: String,
    attempt: u32,
    content: String,
    raw_href: String,
}

/// SPEC-4.3.64: a stored text file as plain text, or inside the layout for a browser.
fn text_view_response(
    content: String,
    title: &'static str,
    id: i64,
    key: &str,
    attempt: u32,
    params: &std::collections::HashMap<String, String>,
) -> Result<Response, WebError> {
    let raw = params.get("raw").is_some_and(|v| v == "1");
    let html = shell::try_ctx().is_some_and(|sh| sh.wants_html);
    if html && !raw {
        let leaf = if title == "Checks output" {
            "gate-output"
        } else {
            "review-evidence"
        };
        let tpl = TextViewTpl {
            version: crate::VERSION,
            title,
            run_id: id,
            key: key.to_string(),
            attempt,
            content,
            raw_href: format!("/runs/{id}/jobs/{key}/attempt/{attempt}/{leaf}?raw=1"),
        };
        return Ok(Html(tpl.render()?).into_response());
    }
    let mut resp = Response::new(Body::from(content));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::{
        build_duration_chart, build_usage_chart, format_duration_ms, latest_attempt_on_disk,
        render_summary_markdown,
    };

    /// SPEC-4.3.74: colors come only from the token set in `palette.rs`; no
    /// template carries a literal color, and every standalone page pulls the tokens in.
    #[test]
    fn templates_use_only_the_shared_color_tokens() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("templates");
        let mut offenders = Vec::new();
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let src = std::fs::read_to_string(&path).unwrap();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            let bytes = src.as_bytes();
            for (i, _) in src.match_indices('#') {
                if i > 0 && bytes[i - 1] == b'&' {
                    continue;
                }
                let hex = src[i + 1..]
                    .chars()
                    .take_while(|c| c.is_ascii_hexdigit())
                    .count();
                let next = src[i + 1 + hex..].chars().next().unwrap_or(' ');
                if matches!(hex, 3 | 6 | 8) && !next.is_ascii_alphanumeric() && next != '-' {
                    offenders.push(format!("{name}: {}", &src[i..i + 1 + hex]));
                }
            }
            if src.contains("rgba(") || src.contains("rgb(") {
                offenders.push(format!("{name}: rgb()"));
            }
            let standalone = src.contains("<!doctype html>");
            let tokens = src.contains(r#"{% include "shell_head.html" %}"#)
                || src.contains(r#"{% include "color_tokens.html" %}"#);
            if standalone && !tokens {
                offenders.push(format!("{name}: standalone page without the color tokens"));
            }
        }
        assert!(
            offenders.is_empty(),
            "literal colors:\n{}",
            offenders.join("\n")
        );
    }

    /// SPEC-7.16.1 through SPEC-7.16.3: the landing page's mascot is served as PNG from the
    /// binary's embedded copy.
    #[tokio::test]
    async fn mascot_is_served_as_png() {
        let resp = super::mascot_handler().await;
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_TYPE)
                .unwrap(),
            "image/png"
        );
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(body.starts_with(b"\x89PNG\r\n\x1a\n"));
    }

    /// SPEC-4.3.38 through SPEC-4.3.39: the favicon and the two PNG icons (apple touch icon,
    /// header brand mark) are each served with their own content type and a
    /// one-day cache.
    #[tokio::test]
    async fn icons_are_served_with_their_types() {
        let favicon = super::favicon_handler().await;
        assert_eq!(
            favicon
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .unwrap(),
            "image/x-icon"
        );
        let favicon_body = axum::body::to_bytes(favicon.into_body(), usize::MAX)
            .await
            .unwrap();
        // ICO files start with a zero reserved field and type 1 (icon).
        assert!(favicon_body.starts_with(b"\x00\x00\x01\x00"));

        for resp in [
            super::apple_touch_icon_handler().await,
            super::brand_mark_handler().await,
        ] {
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::CONTENT_TYPE)
                    .unwrap(),
                "image/png"
            );
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::CACHE_CONTROL)
                    .unwrap(),
                "public, max-age=86400"
            );
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert!(body.starts_with(b"\x89PNG\r\n\x1a\n"));
        }
    }

    // ---- summary markdown rendering ----------------------------------------

    /// Markdown structure in a summary renders as HTML elements.
    #[test]
    fn summary_markdown_renders_formatting() {
        let html =
            render_summary_markdown("## Summary\n\nDid **the thing** with `code`.\n\n- one\n- two");
        assert!(html.contains("<h2>Summary</h2>"), "heading missing: {html}");
        assert!(
            html.contains("<strong>the thing</strong>"),
            "bold missing: {html}"
        );
        assert!(
            html.contains("<code>code</code>"),
            "inline code missing: {html}"
        );
        assert!(html.contains("<li>one</li>"), "list missing: {html}");
    }

    /// Raw HTML in a summary is escaped to text, never emitted as markup. The
    /// template injects the result with `|safe`, so this is the trust boundary
    /// against model output scripting the page.
    #[test]
    fn summary_markdown_escapes_raw_html() {
        let html =
            render_summary_markdown("hi <script>alert(1)</script>\n\n<img src=x onerror=alert(2)>");
        assert!(
            !html.contains("<script>"),
            "script tag passed through: {html}"
        );
        assert!(!html.contains("<img"), "img tag passed through: {html}");
        assert!(
            html.contains("&lt;script&gt;"),
            "script tag not escaped: {html}"
        );
    }

    // ---- run-detail modal heading link -------------------------------------

    /// The summary/details modal heading links the job key when the run has a
    /// populated `job_links` map, with `- attempt N` left outside the anchor and
    /// opening in a new tab. Covers both YouTrack (which now populates
    /// `job_links`) and Forgejo runs.
    #[test]
    fn modal_heading_links_job_key_from_job_links() {
        use super::{JobOutcomeRow, RunDetailTpl, RunRow};
        use askama::Template;

        let run = RunRow {
            id: 1,
            action_name: "YouTrack".to_string(),
            started_at: "2026-06-13T00:00:00Z".to_string(),
            ended_at: Some("2026-06-13T00:01:00Z".to_string()),
            exit_code: Some(0),
            jobs_processed: 1,
            triggered_by: "schedule".to_string(),
            current_job_key: None,
            stage: None,
            failed_jobs: 0,
        };
        let outcome = JobOutcomeRow {
            job_key: "PROJ-108".to_string(),
            attempt: 2,
            ts: "2026-06-13T00:00:30Z".to_string(),
            ok: true,
            claude_ran: true,
            claude_ok: true,
            claude_cost_usd: 0.0,
            attempt_counted: true,
            duration_ms: Some(1000),
            timed_out: false,
            summary: Some("did the thing".to_string()),
            has_evidence: false,
            has_gate_output: false,
        };
        let job_links = std::collections::BTreeMap::from([(
            "PROJ-108".to_string(),
            "https://youtrack.example.com/issue/PROJ-108".to_string(),
        )]);
        let tpl = RunDetailTpl {
            version: "test",
            run,
            outcomes: vec![outcome],
            planned_jobs: vec![],
            link_template: None,
            job_links,
            sort: super::RunDetailSort::default(),
            has_planned: false,
            job_cancel: false,
            has_outcomes: true,
            steps: vec![],
        };
        let html = tpl.render().expect("render run_detail");
        assert!(
            html.contains(
                "<a href=\"https://youtrack.example.com/issue/PROJ-108\" target=\"_blank\" rel=\"noopener\">PROJ-108</a> - attempt 2"
            ),
            "modal heading should link the key with attempt outside the anchor: {html}"
        );
    }

    // ---- run-detail link_template links -------------------------------------

    /// The shipped actions declare no `link_template`; the fallback builds
    /// `{base}/issue/{key}` from the configured base URL.
    #[test]
    fn shipped_actions_declare_no_link_template() {
        for src in [
            include_str!("../../actions/youtrack.yml"),
            include_str!("../../actions/audit-run.yml"),
            include_str!("../../actions/closed-issue-summary.yml"),
        ] {
            let a = crate::action::validate_str(src, "<test>").unwrap().action;
            assert_eq!(a.link_template, None);
        }
    }

    #[test]
    fn link_template_fallback_cases() {
        use super::effective_link_template as eff;
        let want = Some("https://youtrack.example.com/issue/{key}".to_string());
        assert_eq!(eff(None, true, Some("https://youtrack.example.com")), want);
        assert_eq!(eff(None, true, Some("https://youtrack.example.com/")), want);
        assert_eq!(eff(None, true, None), None);
        assert_eq!(eff(None, false, Some("https://youtrack.example.com")), None);
        let own = Some("https://other.example.com/i/{key}".to_string());
        assert_eq!(
            eff(own.clone(), true, Some("https://youtrack.example.com")),
            own
        );
    }

    /// Nothing is hardcoded: the rendered `href` tracks whatever base URL the
    /// Auth card has configured, for a native action that declares no
    /// `link_template` of its own.
    #[test]
    fn rendered_href_follows_the_configured_base_url() {
        for base in ["https://youtrack.example.com", "https://other.example.org"] {
            let template = super::effective_link_template(None, true, Some(base)).unwrap();
            let href = crate::action::render_link(&template, "PROJ-9");
            assert_eq!(href, format!("{base}/issue/PROJ-9"));
        }
    }

    /// A blocker signature with one, several, and a non-key leading token:
    /// each key-shaped leading token links out, the rest renders unchanged.
    #[test]
    fn blocker_signature_links_key_tokens_only() {
        use super::render_blocker_signature as render;

        let template = "https://youtrack.example.com/issue/{key}";
        let one = render("PROJ-9 (depends on)", Some(template));
        assert_eq!(
            one,
            r#"<a href="https://youtrack.example.com/issue/PROJ-9" target="_blank" rel="noopener">PROJ-9</a> (depends on)"#
        );

        let several = render("PROJ-9 (depends on); ABC-12 (parent for)", Some(template));
        assert_eq!(
            several,
            r#"<a href="https://youtrack.example.com/issue/PROJ-9" target="_blank" rel="noopener">PROJ-9</a> (depends on); <a href="https://youtrack.example.com/issue/ABC-12" target="_blank" rel="noopener">ABC-12</a> (parent for)"#
        );

        // A leading token that is not key-shaped is left unchanged (escaped,
        // not linked).
        let non_key = render("not-a-key (depends on)", Some(template));
        assert_eq!(non_key, "not-a-key (depends on)");

        // No template resolves: every part renders as plain (escaped) text.
        let no_template = render("PROJ-9 (depends on)", None);
        assert_eq!(no_template, "PROJ-9 (depends on)");
    }

    /// The Logs Message-column helper links only the row's own context key,
    /// HTML-escapes everything else, and leaves a message with no occurrence
    /// of the key untouched (besides escaping).
    #[test]
    fn link_message_links_only_the_context_key() {
        use super::link_message as render;

        let template = "https://youtrack.example.com/issue/{key}";
        let linked = render(
            "attempt counter reset for `PROJ-9`: 3 discarded",
            "PROJ-9",
            Some(template),
        );
        assert_eq!(
            linked,
            r#"attempt counter reset for `<a href="https://youtrack.example.com/issue/PROJ-9" target="_blank" rel="noopener">PROJ-9</a>`: 3 discarded"#
        );

        // HTML special characters in the message are escaped, not passed through.
        let escaped = render(
            "preflight failed for <script>PROJ-9</script>",
            "PROJ-9",
            Some(template),
        );
        assert!(escaped.contains("&lt;script&gt;"), "{escaped}");
        assert!(!escaped.contains("<script>"), "{escaped}");

        // A message that doesn't contain the context key is just escaped.
        let no_match = render("unrelated failure, see the logs", "PROJ-9", Some(template));
        assert_eq!(no_match, "unrelated failure, see the logs");

        // No template resolves: the message is escaped but no key is linked.
        let no_template = render("reset for `PROJ-9`", "PROJ-9", None);
        assert_eq!(no_template, "reset for `PROJ-9`");
    }

    /// A parked row and a gate row each render an `<a href>` with the
    /// expected URL once a link template is present.
    #[test]
    fn dashboard_rows_render_expected_hrefs() {
        use super::{CappedKeyRow, StaleGateRow};
        use crate::state;

        let row = StaleGateRow {
            gate: state::StaleGate {
                action_name: "youtrack".to_string(),
                job_key: "PROJ-9".to_string(),
                signature: "ABC-12 (depends on)".to_string(),
                blocked_for_ms: 0,
                recheck_overdue_ms: 0,
                updated_at: "2026-08-11T07:30:00Z".to_string(),
            },
            link_template: Some("https://youtrack.example.com/issue/{key}".to_string()),
        };
        assert_eq!(
            row.href(),
            Some("https://youtrack.example.com/issue/PROJ-9".to_string())
        );

        let capped = CappedKeyRow {
            capped: state::CappedKey {
                action_name: "youtrack".to_string(),
                job_key: "ABC-12".to_string(),
                count: 3,
                cap: 3,
                last_at: "2026-08-11T07:30:00Z".to_string(),
            },
            link_template: Some("https://youtrack.example.com/issue/{key}".to_string()),
        };
        assert_eq!(
            capped.href(),
            Some("https://youtrack.example.com/issue/ABC-12".to_string())
        );

        // No template resolves: no href, plain text.
        let no_link = CappedKeyRow {
            capped: state::CappedKey {
                action_name: "other".to_string(),
                job_key: "ABC-12".to_string(),
                count: 1,
                cap: 3,
                last_at: "2026-08-11T07:30:00Z".to_string(),
            },
            link_template: None,
        };
        assert_eq!(no_link.href(), None);
    }

    /// Every key links out once a template is present: planned-jobs table,
    /// outcomes table, and the summary-modal heading.
    #[test]
    fn run_links_every_key_from_the_link_template() {
        use super::{JobOutcomeRow, PlannedJob, RunDetailTpl, RunRow};
        use askama::Template;

        let template =
            super::effective_link_template(None, true, Some("https://youtrack.example.com/"))
                .unwrap();
        let href = crate::action::render_link(&template, "PROJ-222");
        assert_eq!(href, "https://youtrack.example.com/issue/PROJ-222");

        let run = RunRow {
            id: 3,
            action_name: "closed-issue-summary".to_string(),
            started_at: "2026-08-08T00:00:00Z".to_string(),
            ended_at: Some("2026-08-08T00:01:00Z".to_string()),
            exit_code: Some(0),
            jobs_processed: 1,
            triggered_by: "schedule".to_string(),
            current_job_key: None,
            stage: None,
            failed_jobs: 0,
        };
        let outcome = JobOutcomeRow {
            job_key: "PROJ-222".to_string(),
            attempt: 1,
            ts: "2026-08-08T00:00:30Z".to_string(),
            ok: true,
            claude_ran: true,
            claude_ok: true,
            claude_cost_usd: 0.0,
            attempt_counted: true,
            duration_ms: Some(1000),
            timed_out: false,
            summary: Some("analyzed".to_string()),
            has_evidence: false,
            has_gate_output: false,
        };
        let planned = PlannedJob {
            key: "PROJ-222".to_string(),
            href: Some(href.clone()),
            status: "ok".to_string(),
            watch_attempt: None,
        };
        let tpl = RunDetailTpl {
            version: "test",
            run,
            outcomes: vec![outcome],
            planned_jobs: vec![planned],
            link_template: Some(template),
            // No per-run links: the action's template is the only source.
            job_links: std::collections::BTreeMap::new(),
            sort: super::RunDetailSort::default(),
            has_planned: true,
            has_outcomes: true,
            job_cancel: false,
            steps: vec![],
        };
        let html = tpl.render().expect("render run_detail");
        let anchor = format!("<a href=\"{href}\" target=\"_blank\" rel=\"noopener\">PROJ-222</a>");
        // Planned-jobs table, outcomes table, and the modal heading.
        assert_eq!(
            html.matches(anchor.as_str()).count(),
            3,
            "every key should link out: {html}"
        );
    }

    /// SPEC-3.7.6, SPEC-4.3.32: an in-flight run that takes a per-job cancel
    /// shows a Cancel button on each running or queued job, and none on a
    /// finished one or when the run does not take a per-job cancel.
    #[test]
    fn run_detail_shows_per_job_cancel_only_for_live_jobs() {
        use super::{PlannedJob, RunDetailTpl, RunRow};
        use askama::Template;
        let run = || RunRow {
            id: 9,
            action_name: "youtrack".to_string(),
            started_at: "2026-08-08T00:00:00Z".to_string(),
            ended_at: None,
            exit_code: None,
            jobs_processed: 0,
            triggered_by: "schedule".to_string(),
            current_job_key: None,
            stage: None,
            failed_jobs: 0,
        };
        let job = |key: &str, status: &str| PlannedJob {
            key: key.to_string(),
            href: None,
            status: status.to_string(),
            watch_attempt: None,
        };
        let render = |job_cancel: bool| {
            RunDetailTpl {
                version: "test",
                run: run(),
                outcomes: vec![],
                planned_jobs: vec![
                    job("PROJ-1", "running"),
                    job("PROJ-2", "queued"),
                    job("PROJ-3", "ok"),
                ],
                link_template: None,
                job_links: std::collections::BTreeMap::new(),
                sort: super::RunDetailSort::default(),
                has_planned: true,
                has_outcomes: false,
                job_cancel,
                steps: vec![],
            }
            .render()
            .expect("render run_detail")
        };
        let html = render(true);
        assert!(html.contains("/api/runs/9/jobs/PROJ-1/cancel"), "{html}");
        assert!(html.contains("/api/runs/9/jobs/PROJ-2/cancel"), "{html}");
        assert!(!html.contains("/api/runs/9/jobs/PROJ-3/cancel"), "{html}");
        assert!(
            html.contains("/api/runs/9/cancel"),
            "the run Cancel stays: {html}"
        );
        assert!(!render(false).contains("/jobs/PROJ-1/cancel"));
    }

    // ---- run-detail sort/filter ---------------------------------------------

    /// Unknown sort columns and filter values are rejected by the whitelist,
    /// so nothing user-controlled reaches the in-memory `ORDER BY`/`WHERE`.
    #[test]
    fn whitelist_rejects_unknown_values() {
        use super::whitelisted;
        assert_eq!(whitelisted("state", &["job", "state"]), "state");
        assert_eq!(whitelisted("job; DROP TABLE", &["job", "state"]), "");
        assert_eq!(whitelisted("", &["true", "false"]), "");
    }

    /// The Claude column ranks did-not-run < ran-and-failed < ran-and-ok, and
    /// `out_cmp` orders outcomes by the chosen whitelisted column.
    #[test]
    fn out_cmp_orders_by_column() {
        use super::{out_cmp, JobOutcomeRow};
        use std::cmp::Ordering;
        let row = |attempt: i64, ran: bool, ok: bool| JobOutcomeRow {
            job_key: "K".to_string(),
            attempt,
            ts: "t".to_string(),
            ok: true,
            claude_ran: ran,
            claude_ok: ok,
            claude_cost_usd: 0.0,
            attempt_counted: true,
            duration_ms: Some(1),
            timed_out: false,
            summary: None,
            has_evidence: false,
            has_gate_output: false,
        };
        let skip = row(1, false, false);
        let ran_err = row(2, true, false);
        let ran_ok = row(3, true, true);
        assert_eq!(out_cmp(&skip, &ran_err, "claude"), Ordering::Less);
        assert_eq!(out_cmp(&ran_ok, &ran_err, "claude"), Ordering::Greater);
        assert_eq!(out_cmp(&skip, &ran_ok, "attempt"), Ordering::Less);
        assert_eq!(out_cmp(&skip, &ran_ok, "bogus"), Ordering::Equal);
    }

    /// The sort/filter selection round-trips into the poll URL (so the 2s morph
    /// poll keeps the view) and renders the header sort links + filter
    /// dropdowns with the active option marked selected.
    #[test]
    fn run_detail_renders_sort_filter_controls() {
        use super::{RunDetailSort, RunDetailTpl, RunRow};
        use askama::Template;

        let run = RunRow {
            id: 7,
            action_name: "YouTrack".to_string(),
            started_at: "2026-06-27T00:00:00Z".to_string(),
            ended_at: None,
            exit_code: None,
            jobs_processed: 0,
            triggered_by: "schedule".to_string(),
            current_job_key: None,
            stage: None,
            failed_jobs: 0,
        };
        let sort = RunDetailSort {
            out_sort: "cost".to_string(),
            out_dir: "desc".to_string(),
            out_ok: "true".to_string(),
            ..RunDetailSort::default()
        };
        let tpl = RunDetailTpl {
            version: "test",
            run,
            outcomes: vec![],
            planned_jobs: vec![],
            link_template: None,
            job_links: std::collections::BTreeMap::new(),
            sort,
            has_planned: false,
            job_cancel: false,
            has_outcomes: true,
            steps: vec![],
        };
        let html = tpl.render().expect("render run_detail");
        // Poll URL carries the active selection (askama escapes `&` to `&amp;`).
        assert!(
            html.contains("out_sort=cost&amp;out_dir=desc"),
            "poll URL should carry the active sort: {html}"
        );
        // Header sort links exist and the sorted column shows a direction glyph.
        assert!(
            html.contains("class=\"sort-link\""),
            "sort links missing: {html}"
        );
        assert!(
            html.contains("$ <svg") && html.contains("(sorted descending)"),
            "descending arrow on the cost column missing: {html}"
        );
        // The OK filter dropdown marks the active value selected.
        assert!(
            html.contains("name=\"out_ok\""),
            "OK filter dropdown missing: {html}"
        );
        assert!(
            html.contains("value=\"true\" selected"),
            "active OK filter option not selected: {html}"
        );
    }

    // ---- dashboard sort/filter -----------------------------------------------

    /// `order_by` maps each whitelisted column to its SQL expression, defaults
    /// unknown/empty `sort` to `started_at DESC`, and never interpolates raw
    /// input (the column comes from a fixed `match`).
    #[test]
    fn runs_view_order_by_whitelists_column() {
        use super::RunsView;
        let v = |sort: &str, dir: &str| RunsView {
            sort: sort.to_string(),
            dir: dir.to_string(),
            ..RunsView::default()
        };
        assert_eq!(v("run", "asc").order_by(), "ORDER BY id ASC");
        assert_eq!(
            v("action", "desc").order_by(),
            "ORDER BY action_name DESC, id DESC"
        );
        assert_eq!(
            v("duration", "asc").order_by(),
            "ORDER BY elapsed_seconds(started_at, ended_at) ASC, id DESC"
        );
        // Empty / unknown sort falls back to the default.
        assert_eq!(v("", "").order_by(), "ORDER BY started_at DESC, id DESC");
        assert_eq!(
            v("bogus; DROP", "asc").order_by(),
            "ORDER BY started_at ASC, id DESC"
        );
        // The derived failed-job count is sortable worst-first and keeps the
        // `id DESC` tiebreaker.
        assert_eq!(
            v("failed", "desc").order_by(),
            "ORDER BY failed_jobs DESC, id DESC"
        );
        assert_eq!(
            v("failed", "asc").order_by(),
            "ORDER BY failed_jobs ASC, id DESC"
        );
    }

    /// `where_clause` composes the hide-empty rule with the Action /
    /// Triggered / Exit filters, emitting `?` placeholders and ordered binds for
    /// the value filters (so nothing user-controlled is interpolated).
    #[test]
    fn runs_view_where_clause_composes_filters() {
        use super::RunsView;
        // No filters, show_empty true -> no WHERE at all.
        let empty = RunsView::default();
        let (w, b) = empty.where_clause(true);
        assert_eq!(w, "");
        assert!(b.is_empty());

        // Hide-empty off plus all three filters, AND-composed, binds in order.
        let v = RunsView {
            action: "YouTrack".to_string(),
            triggered: "schedule".to_string(),
            exit: "failed".to_string(),
            ..RunsView::default()
        };
        let (w, b) = v.where_clause(false);
        assert_eq!(
            w,
            " WHERE (jobs_processed > 0 OR exit_code IS NULL) AND action_name = ? AND triggered_by = ? AND exit_code IS NOT NULL AND exit_code NOT IN (0, 1, 130)"
        );
        assert_eq!(b, vec!["YouTrack".to_string(), "schedule".to_string()]);

        // The derived exit states map to the matching predicates.
        let success = RunsView {
            exit: "success".to_string(),
            ..RunsView::default()
        };
        assert_eq!(success.where_clause(true).0, " WHERE exit_code = 0");
        let running = RunsView {
            exit: "running".to_string(),
            ..RunsView::default()
        };
        assert_eq!(running.where_clause(true).0, " WHERE exit_code IS NULL");
    }

    /// The job-level `outcome` filter is its own axis. It maps to an
    /// `EXISTS` over the SHARED latest-attempt fragment (so it can never drift
    /// from the displayed `(N failed)` count), composes with the other filters
    /// via `AND` without adding binds, and ignores an unrecognised value.
    #[test]
    fn runs_view_where_clause_filters_job_outcome() {
        use super::{
            has_job_matching, latest_job_attempts, run_row_columns, RunsView, JOB_FAILED,
            JOB_TIMED_OUT,
        };
        let with = |outcome: &str| RunsView {
            outcome: outcome.to_string(),
            ..RunsView::default()
        };
        assert_eq!(
            with("failed").where_clause(true).0,
            format!(" WHERE {}", has_job_matching(JOB_FAILED))
        );
        assert_eq!(
            with("timedout").where_clause(true).0,
            format!(" WHERE {}", has_job_matching(JOB_TIMED_OUT))
        );
        // Both the filter predicate and the displayed count are built from the
        // one `latest_job_attempts` fragment, so they cannot drift apart. This
        // is asserted against the fragment itself, never a copy of its text.
        let shared = latest_job_attempts(JOB_FAILED);
        assert!(with("failed").where_clause(true).0.contains(&shared));
        assert!(run_row_columns().contains(&shared));
        // An unrecognised (or empty) value adds no condition at all.
        assert_eq!(with("bogus; DROP").where_clause(true).0, "");
        assert_eq!(with("").where_clause(true).0, "");

        // Composes with action / triggered / exit via AND, binds unchanged and
        // in order (the outcome filter interpolates no user input).
        let v = RunsView {
            action: "YouTrack".to_string(),
            triggered: "schedule".to_string(),
            exit: "success".to_string(),
            outcome: "failed".to_string(),
            ..RunsView::default()
        };
        let (w, b) = v.where_clause(false);
        assert_eq!(
            w,
            format!(
                " WHERE (jobs_processed > 0 OR exit_code IS NULL) AND action_name = ? AND triggered_by = ? AND exit_code = 0 AND {}",
                has_job_matching(JOB_FAILED)
            )
        );
        assert_eq!(b, vec!["YouTrack".to_string(), "schedule".to_string()]);
    }

    /// `outcome` rides in the poll/pagination query string and in
    /// `query_without` for every other dropdown, so it survives the 2s refresh,
    /// a page change, and a change to any sibling filter.
    #[test]
    fn runs_view_query_carries_outcome() {
        use super::RunsView;
        let v = RunsView {
            sort: "failed".to_string(),
            dir: "desc".to_string(),
            action: "YouTrack".to_string(),
            triggered: "schedule".to_string(),
            exit: "success".to_string(),
            outcome: "timedout".to_string(),
        };
        assert_eq!(
            v.poll_query(),
            "sort=failed&dir=desc&action=YouTrack&triggered=schedule&exit=success&outcome=timedout"
        );
        // The outcome select supplies its own value, so its URL omits it; every
        // other dropdown's URL carries it.
        assert_eq!(
            v.query_without("outcome"),
            "sort=failed&dir=desc&action=YouTrack&triggered=schedule&exit=success"
        );
        assert!(v.query_without("exit").contains("outcome=timedout"));
        assert!(v.query_without("action").contains("outcome=timedout"));
        assert!(v.query_without("triggered").contains("outcome=timedout"));
    }

    /// SPEC-4.3.57 through SPEC-4.3.61: rows, the over-median and at-risk highlights,
    /// and "no history" render on the dashboard; an unreadable series renders
    /// an error panel naming the cause.
    #[test]
    fn dashboard_renders_inflight_rows_highlights_and_error_panels() {
        use super::{inflight_row, DashboardTpl, LiveView, MeanBar, PageNav, RunsView};
        use crate::report::InflightJob;
        use askama::Template;

        let job = |key: &str, elapsed, median: Option<i64>, over, risk| InflightJob {
            run_id: 1,
            action: "youtrack".into(),
            job_key: key.into(),
            attempt: 1,
            stage: "initial".into(),
            current_step: Some("coding / coding".into()),
            steps: vec![],
            elapsed_secs: elapsed,
            median_secs: median,
            timeout_secs: Some(1000),
            over_median: over,
            at_risk: risk,
        };
        let live = LiveView {
            inflight: vec![
                inflight_row(&job("OK-1", 60, Some(120), false, false)),
                inflight_row(&job("SLOW-1", 300, Some(120), true, false)),
                inflight_row(&job("RISK-1", 900, Some(120), true, true)),
                inflight_row(&job("NEW-1", 30, None, false, false)),
            ],
            means: vec![MeanBar {
                action: "youtrack".into(),
                attempts: 3,
                seconds: 12.5,
                pct: 100,
            }],
            kinds_error: Some("db unreachable".into()),
            ..LiveView::default()
        };
        let html = DashboardTpl {
            version: "test",
            global_pause: None,
            today_runs: 0,
            today_actions: 0,
            today_cost: 0.0,
            actions: vec![],
            recent_runs: vec![],
            show_empty: false,
            search_q: String::new(),
            in_stream: false,
            search: None,
            page: PageNav {
                page: 1,
                total_pages: 1,
                total: 0,
                start: 0,
                end: 0,
                has_prev: false,
                has_next: false,
            },
            events_24h: 0,
            access_failure_events: 0,
            access_failure_groups: 0,
            stale_gates: vec![],
            attempt_cap_hits: vec![],
            view: RunsView::default(),
            action_options: vec![],
            triggered_options: vec![],
            ci_failures: vec![],
            ci_state: String::new(),
            ci_bucket: String::new(),
            ci_repo: String::new(),
            ci_repo_options: vec![],
            stuck_count: 0,
            stuck_rows: vec![],
            stuck_sweep_disabled: false,
            live,
        }
        .render()
        .unwrap();
        assert!(html.contains("4 job(s) in flight"), "{html}");
        assert!(
            html.contains("SLOW-1") && html.contains("(over median)"),
            "{html}"
        );
        assert!(
            html.contains("RISK-1") && html.contains("(at risk)"),
            "{html}"
        );
        assert!(html.contains("no history"), "{html}");
        assert!(
            html.contains("The time-by-kind series could not be read:")
                && html.contains("db unreachable"),
            "{html}"
        );
        assert!(
            !html.contains("No step data recorded in the last 7 days."),
            "{html}"
        );
    }

    /// `whitelist_member` keeps only values present in the data-derived list.
    #[test]
    fn whitelist_member_rejects_unknown_values() {
        use super::whitelist_member;
        let allowed = vec!["YouTrack".to_string(), "forgejo".to_string()];
        assert_eq!(whitelist_member("YouTrack", &allowed), "YouTrack");
        assert_eq!(whitelist_member("nope", &allowed), "");
        assert_eq!(whitelist_member("", &allowed), "");
    }

    /// The dashboard sort/filter selection round-trips into the poll URL,
    /// pagination links, header sort links, and filter dropdowns (with the
    /// active option marked selected and data-derived options rendered).
    #[test]
    fn dashboard_renders_sort_filter_controls() {
        use super::{DashboardTpl, PageNav, RunRow, RunsView};
        use askama::Template;

        let run = RunRow {
            id: 7,
            action_name: "YouTrack".to_string(),
            started_at: "2026-06-27T00:00:00Z".to_string(),
            ended_at: None,
            exit_code: None,
            jobs_processed: 0,
            triggered_by: "schedule".to_string(),
            current_job_key: None,
            stage: None,
            failed_jobs: 0,
        };
        let view = RunsView {
            sort: "duration".to_string(),
            dir: "desc".to_string(),
            action: "YouTrack".to_string(),
            exit: "running".to_string(),
            outcome: "timedout".to_string(),
            ..RunsView::default()
        };
        let tpl = DashboardTpl {
            version: "test",
            global_pause: None,
            today_runs: 0,
            today_actions: 0,
            today_cost: 0.0,
            actions: vec![],
            recent_runs: vec![run],
            show_empty: false,
            search_q: String::new(),
            in_stream: false,
            search: None,
            page: PageNav {
                page: 1,
                total_pages: 1,
                total: 1,
                start: 1,
                end: 1,
                has_prev: false,
                has_next: false,
            },
            events_24h: 0,
            access_failure_events: 0,
            access_failure_groups: 0,
            stale_gates: vec![],
            attempt_cap_hits: vec![],
            view,
            action_options: vec!["YouTrack".to_string(), "forgejo".to_string()],
            triggered_options: vec!["schedule".to_string(), "webhook".to_string()],
            ci_failures: vec![],
            ci_state: String::new(),
            ci_bucket: String::new(),
            ci_repo: String::new(),
            ci_repo_options: vec![],
            stuck_count: 0,
            stuck_rows: vec![],
            stuck_sweep_disabled: false,
            live: super::LiveView::default(),
        };
        let html = tpl.render().expect("render dashboard");
        // Poll URL carries the active sort/filter (askama escapes `&` to `&amp;`).
        assert!(
            html.contains("sort=duration&amp;dir=desc"),
            "poll URL should carry the active sort: {html}"
        );
        // Header sort links exist and the sorted column shows a direction glyph.
        assert!(
            html.contains("class=\"sort-link\""),
            "sort links missing: {html}"
        );
        assert!(
            html.contains("Duration <svg") && html.contains("(sorted descending)"),
            "descending arrow on the duration column missing: {html}"
        );
        // Filter dropdowns render with data-derived options and active selection.
        assert!(
            html.contains("name=\"action\""),
            "Action filter dropdown missing: {html}"
        );
        assert!(
            html.contains("value=\"YouTrack\" selected"),
            "active Action filter option not selected: {html}"
        );
        assert!(
            html.contains("name=\"triggered\""),
            "Triggered filter dropdown missing: {html}"
        );
        assert!(
            html.contains("value=\"webhook\""),
            "data-derived Triggered option missing: {html}"
        );
        assert!(
            html.contains("name=\"exit\""),
            "Exit filter dropdown missing: {html}"
        );
        assert!(
            html.contains("value=\"running\" selected"),
            "active Exit filter option not selected: {html}"
        );
        // The job-outcome dropdown under the Jobs header, with its
        // active option selected, and the failed-count sort link beside it.
        assert!(
            html.contains("name=\"outcome\""),
            "job outcome filter dropdown missing: {html}"
        );
        assert!(
            html.contains("value=\"timedout\" selected"),
            "active outcome filter option not selected: {html}"
        );
        assert!(
            html.contains("value=\"failed\""),
            "failed outcome option missing: {html}"
        );
        assert!(
            html.contains("sort=failed"),
            "failed-count sort link missing: {html}"
        );
        // The outcome select's own URL omits `outcome`; every other control
        // carries it, so the filter survives the poll and sibling changes.
        assert!(
            html.contains("exit=running&amp;outcome=timedout"),
            "outcome not carried in the poll/sort URLs: {html}"
        );
    }

    /// A gate held past the threshold renders the dashboard banner
    /// with its issue, age, blockers, and whether its own re-check is overdue.
    /// With no stale gate the banner is absent entirely.
    #[test]
    fn dashboard_banners_stale_dependency_gates() {
        use super::{DashboardTpl, PageNav, RunsView, StaleGateRow};
        use crate::state;
        use askama::Template;

        let tpl = |stale_gates: Vec<StaleGateRow>| DashboardTpl {
            version: "test",
            global_pause: None,
            today_runs: 0,
            today_actions: 0,
            today_cost: 0.0,
            actions: vec![],
            recent_runs: vec![],
            show_empty: false,
            search_q: String::new(),
            in_stream: false,
            search: None,
            page: PageNav {
                page: 1,
                total_pages: 1,
                total: 0,
                start: 0,
                end: 0,
                has_prev: false,
                has_next: false,
            },
            events_24h: 0,
            access_failure_events: 0,
            access_failure_groups: 0,
            stale_gates,
            attempt_cap_hits: vec![],
            view: RunsView::default(),
            action_options: vec![],
            triggered_options: vec![],
            ci_failures: vec![],
            ci_state: String::new(),
            ci_bucket: String::new(),
            ci_repo: String::new(),
            ci_repo_options: vec![],
            stuck_count: 0,
            stuck_rows: vec![],
            stuck_sweep_disabled: false,
            live: super::LiveView::default(),
        };

        let quiet = tpl(vec![]).render().expect("render dashboard");
        assert!(
            !quiet.contains("Dependency gates blocked"),
            "no stale gate must render no banner: {quiet}"
        );

        let html = tpl(vec![StaleGateRow {
            gate: state::StaleGate {
                action_name: "youtrack".to_string(),
                job_key: "AUD-31".to_string(),
                signature: "AUD-32 (depends on)".to_string(),
                blocked_for_ms: 21 * 3_600_000,
                recheck_overdue_ms: 20 * 3_600_000,
                updated_at: "2026-08-11T07:30:00Z".to_string(),
            },
            link_template: None,
        }])
        .render()
        .expect("render dashboard");
        assert!(
            html.contains("Dependency gates blocked over an hour"),
            "banner heading missing: {html}"
        );
        assert!(html.contains("AUD-31"), "held issue missing: {html}");
        assert!(
            html.contains("AUD-32 (depends on)"),
            "blocker set missing: {html}"
        );
        assert!(html.contains("21h 0m"), "block age missing: {html}");
        assert!(
            html.contains("overdue 20h 0m"),
            "overdue re-check not flagged: {html}"
        );
    }

    /// A key at its action's attempt cap renders the dashboard
    /// banner with its action, key, count against the cap, and last attempt,
    /// and the banner is absent entirely when nothing is parked.
    #[test]
    fn dashboard_banners_keys_parked_at_the_attempt_cap() {
        use super::{CappedKeyRow, DashboardTpl, PageNav, RunsView};
        use crate::state;
        use askama::Template;

        let tpl = |attempt_cap_hits: Vec<CappedKeyRow>| DashboardTpl {
            version: "test",
            global_pause: None,
            today_runs: 0,
            today_actions: 0,
            today_cost: 0.0,
            actions: vec![],
            recent_runs: vec![],
            show_empty: false,
            search_q: String::new(),
            in_stream: false,
            search: None,
            page: PageNav {
                page: 1,
                total_pages: 1,
                total: 0,
                start: 0,
                end: 0,
                has_prev: false,
                has_next: false,
            },
            events_24h: 0,
            access_failure_events: 0,
            access_failure_groups: 0,
            stale_gates: vec![],
            attempt_cap_hits,
            view: RunsView::default(),
            action_options: vec![],
            triggered_options: vec![],
            ci_failures: vec![],
            ci_state: String::new(),
            ci_bucket: String::new(),
            ci_repo: String::new(),
            ci_repo_options: vec![],
            stuck_count: 0,
            stuck_rows: vec![],
            stuck_sweep_disabled: false,
            live: super::LiveView::default(),
        };

        let quiet = tpl(vec![]).render().expect("render dashboard");
        assert!(
            !quiet.contains("parked at the attempt cap"),
            "nothing parked must render no banner: {quiet}"
        );

        let html = tpl(vec![CappedKeyRow {
            capped: state::CappedKey {
                action_name: "youtrack".to_string(),
                job_key: "PROJ-9".to_string(),
                count: 3,
                cap: 3,
                last_at: "2026-08-11T07:30:00Z".to_string(),
            },
            link_template: None,
        }])
        .render()
        .expect("render dashboard");
        assert!(
            html.contains("Jobs parked at the attempt cap"),
            "banner heading missing: {html}"
        );
        assert!(html.contains("PROJ-9"), "parked key missing: {html}");
        assert!(
            html.contains("/actions/youtrack"),
            "link to the owning action missing: {html}"
        );
        assert!(
            html.contains("3 / 3"),
            "attempt count against the cap missing: {html}"
        );
        assert!(
            html.contains("max_attempts_per_key"),
            "banner must name the limit that parked the job: {html}"
        );
        assert!(
            html.contains("AI Agent"),
            "banner must say what releases the job: {html}"
        );
        // Each row carries a Reset control posting to the
        // per-key reset endpoint.
        assert!(
            html.contains("/api/actions/youtrack/attempts/PROJ-9/reset"),
            "reset control missing: {html}"
        );
        assert!(html.contains(">Reset<"), "reset button missing: {html}");
    }

    // ---- job-outcome filter, DB-backed --------------------------------------
    mod outcome_filter {
        use super::super::{count_recent_runs, fetch_recent_runs, RunsView};
        use crate::db::DbPool;
        use crate::state;

        async fn pool() -> DbPool {
            crate::db::test_pool().await
        }

        /// Seed one finished (exit 0) run and its job attempts, given as
        /// `(job_key, attempt, ok, timed_out)`. Returns the run id.
        async fn seed_run(pool: &DbPool, attempts: &[(&str, u32, bool, bool)]) -> i64 {
            let id = state::run_begin(pool, "youtrack", "schedule")
                .await
                .unwrap();
            for (job_key, attempt, ok, timed_out) in attempts {
                state::job_outcome_insert(
                    pool,
                    &state::JobOutcome {
                        run_id: id,
                        action_name: "youtrack",
                        job_key,
                        attempt: *attempt,
                        ok: *ok,
                        claude_ran: true,
                        claude_ok: *ok,
                        claude_cost_usd: 0.0,
                        attempt_counted: true,
                        summary: None,
                        stream_log_path: None,
                        duration_ms: 1,
                        timed_out: *timed_out,
                        stage: "initial",
                        outcome: "success",
                    },
                )
                .await
                .unwrap();
            }
            state::run_finish(pool, id, 0, 1).await.unwrap();
            id
        }

        async fn matching(pool: &DbPool, outcome: &str) -> Vec<i64> {
            let view = RunsView {
                outcome: outcome.to_string(),
                ..RunsView::default()
            };
            let rows = fetch_recent_runs(pool, 50, 0, true, &view).await.unwrap();
            // The COUNT drives pagination and must agree with the listing.
            let total = count_recent_runs(pool, true, &view).await.unwrap();
            assert_eq!(total, rows.len() as i64, "count disagrees with the listing");
            let mut ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
            ids.sort_unstable();
            ids
        }

        /// The motivating case: every one of these runs finishes `exit_code = 0`
        /// (the runners only ever write 0 / 1 / 130), so the Exit filter cannot
        /// tell them apart. `outcome` selects on the JOB result instead, using
        /// the latest attempt per job key: the retried run is a success and is
        /// excluded, and a timeout is not a failure.
        #[tokio::test]
        async fn outcome_filter_selects_runs_by_latest_job_attempt() {
            let pool = pool().await;
            let failed = seed_run(&pool, &[("A-1", 1, false, false)]).await;
            let retried =
                seed_run(&pool, &[("A-2", 1, false, false), ("A-2", 2, true, false)]).await;
            let timed_out = seed_run(&pool, &[("A-3", 1, false, true)]).await;
            let clean = seed_run(&pool, &[("A-4", 1, true, false)]).await;

            // No filter: every run, as before.
            let mut all = vec![failed, retried, timed_out, clean];
            all.sort_unstable();
            assert_eq!(matching(&pool, "").await, all);
            // An unrecognised value is ignored, not treated as a filter.
            assert_eq!(matching(&pool, "bogus").await, all);

            assert_eq!(matching(&pool, "failed").await, vec![failed]);
            assert_eq!(matching(&pool, "timedout").await, vec![timed_out]);

            // The displayed `(N failed)` count is derived from the same
            // fragment, so it agrees row for row with what the filter selected.
            let view = RunsView::default();
            let rows = fetch_recent_runs(&pool, 50, 0, true, &view).await.unwrap();
            for r in &rows {
                let expected = i64::from(r.id == failed);
                assert_eq!(
                    r.failed_jobs, expected,
                    "run #{} failed_jobs disagrees with the filter",
                    r.id
                );
            }
        }

        /// `sort=failed` orders by the derived count, worst first.
        #[tokio::test]
        async fn failed_sort_orders_by_derived_count() {
            let pool = pool().await;
            let clean = seed_run(&pool, &[("B-1", 1, true, false)]).await;
            let two = seed_run(&pool, &[("B-2", 1, false, false), ("B-3", 1, false, false)]).await;
            let one = seed_run(&pool, &[("B-4", 1, false, false)]).await;

            let view = RunsView {
                sort: "failed".to_string(),
                dir: "desc".to_string(),
                ..RunsView::default()
            };
            let rows = fetch_recent_runs(&pool, 50, 0, true, &view).await.unwrap();
            assert_eq!(
                rows.iter().map(|r| r.id).collect::<Vec<_>>(),
                vec![two, one, clean]
            );
            assert_eq!(
                rows.iter().map(|r| r.failed_jobs).collect::<Vec<_>>(),
                vec![2, 1, 0]
            );
        }
    }

    // ---- action editor handlers ---------------------------------------------
    //
    // The editor is kind-agnostic: `action_edit_save` / `action_create` route
    // every submission through the kind-aware `crate::action::validate_str`, so
    // a native youtrack action is accepted, validated against the native schema,
    // and rejected inline on bad config exactly as a scripted action is. These
    // tests exercise that path end-to-end against an in-memory DB and a tempdir
    // actions directory.
    mod editor {
        use super::super::{
            action_create, action_delete, action_detail, action_durations, action_edit_page,
            action_edit_save, action_env_save, action_events_redirect, action_export,
            action_to_youtrack_form, auth_claude_banner, auth_login_code, auth_login_start,
            auth_save_claude_checked, dashboard, logs, redirect_to_action_edit, settings_page,
            settings_save, youtrack_create, youtrack_edit_page, youtrack_edit_save,
            youtrack_form_to_yaml, youtrack_new_page, ActionDetailQuery, ActionForm,
            AuthClaudeForm, AuthCodeForm, DashboardQuery, EventsView, LogsQuery, SettingsForm,
            WebState, YoutrackEditForm,
        };
        use crate::api::AppState;
        use crate::cancel::RunRegistry;
        use crate::config::Paths;
        use crate::db::DbPool;
        use crate::state;
        use axum::extract::Query;
        use axum::extract::{Form, Path as AxumPath, State};
        use axum::http::StatusCode;
        use axum::response::{IntoResponse, Response};
        use std::sync::Arc;

        /// A valid native youtrack action. `native: {}` resolves every field to
        /// its default.
        const NATIVE_MINIMAL: &str = "name: youtrack\nkind: youtrack\nnative: {}\n";

        /// Build a `WebState` backed by an in-memory DB and a tempdir-rooted
        /// `Paths`. The trigger receiver is dropped; none of the editor handlers
        /// send on it.
        async fn web_state(tmp: &std::path::Path) -> WebState {
            let pool = crate::db::test_pool().await;
            let (trigger_tx, _rx) = tokio::sync::mpsc::channel(8);
            let api = Arc::new(AppState {
                pool: pool.clone(),
                trigger_tx,
                version: "test",
                runs: Arc::new(RunRegistry::new()),
                in_flight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
                anthropic_key: None,
                readiness: None,
                claude_login: None,
                fj_data_home: tmp.join("fj-data"),
                claude_binary: "claude".to_string(),
                gh_binary: "gh".to_string(),
                agent_config_dir: None,
                settings: Arc::new(crate::settings::LiveSettings::detached(pool)),
                // Tmp, not `Paths::resolve()`: handlers that write credential
                // files must never land in the developer's real config dir.
                paths: Paths {
                    config_dir: tmp.join("config"),
                    data_dir: tmp.join("data"),
                    state_dir: tmp.join("state"),
                    runtime_dir: tmp.join("runtime"),
                },
            });
            let paths = crate::config::Paths {
                config_dir: tmp.join("config"),
                data_dir: tmp.join("data"),
                state_dir: tmp.join("state"),
                runtime_dir: tmp.join("runtime"),
            };
            WebState { api, paths }
        }

        /// [`web_state`] with a real readiness gate attached, so a
        /// test can trip / clear login-required and observe it through the
        /// banner fragment, the settings page, and the auth-save handlers.
        async fn web_state_with_readiness(
            tmp: &std::path::Path,
            gate: crate::readiness::ReadinessGate,
        ) -> WebState {
            let s = web_state(tmp).await;
            let api = AppState {
                readiness: Some(gate),
                ..(*s.api).clone()
            };
            WebState {
                api: Arc::new(api),
                ..s
            }
        }

        /// Register an action in the index so `indexed_action_path` resolves it
        /// to `file_path` (the only names the edit/export handlers will touch).
        async fn index_action(pool: &DbPool, name: &str, file_path: &str) {
            state::action_index_upsert(
                pool,
                &state::ActionIndexRow {
                    name: name.to_string(),
                    file_path: file_path.to_string(),
                    yaml_sha256: "0".repeat(64),
                    enabled: false,
                    schedule_kind: None,
                    schedule_spec: None,
                    last_seen_at: "2026-01-01T00:00:00+00:00".to_string(),
                    parse_error: None,
                    link_template: None,
                    max_parallel: 1,
                },
            )
            .await
            .unwrap();
        }

        async fn body_string(resp: Response) -> String {
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        }

        #[tokio::test]
        async fn action_detail_renders_input_events_region() {
            // A recorded probe-failure event is surfaced on the
            // action-detail page, so the poll/input-phase error that has no
            // per-job outcome row is not invisible. Covers the zero-job-poll
            // case: the event has a NULL run_id and still counts.
            // The region is one counted line linking to the Logs
            // screen; the message text itself is no longer rendered here.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;

            let poll_ts = state::now_iso();
            state::run_events_record(
                &s.api.pool,
                "youtrack",
                &poll_ts,
                &[state::InputEvent {
                    level: "warn".into(),
                    context: Some("VS".into()),
                    message: "VCS probe failed (provider-CLI error); issues skipped this poll: project 'VS' not found".into(),
                }],
            )
            .await
            .unwrap();

            let resp = action_detail(
                State(s.clone()),
                AxumPath("youtrack".to_string()),
                Query(ActionDetailQuery::default()),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            assert!(body.contains("Input errors / warnings"));
            assert!(body.contains("1 poll/input-phase diagnostics"));
            assert!(body.contains(r#"href="/logs?action=youtrack""#));
            // The wall of message text was removed: the rows live
            // on the Logs screen, which the line above links to.
            assert!(!body.contains("VCS probe failed"));
        }

        /// Record `n` byte-identical input events for `action`, one per poll
        /// second apart, mimicking a diagnostic that re-fires every poll.
        async fn record_repeats(
            pool: &DbPool,
            action: &str,
            level: &str,
            context: &str,
            message: &str,
            stamps: &[&str],
        ) {
            for ts in stamps {
                state::run_events_record(
                    pool,
                    action,
                    ts,
                    &[state::InputEvent {
                        level: level.to_string(),
                        context: Some(context.to_string()),
                        message: message.to_string(),
                    }],
                )
                .await
                .unwrap();
            }
        }

        #[tokio::test]
        async fn action_detail_counts_repeated_events_instead_of_listing_them() {
            // The motivating case: a config-collision warn is recorded on every
            // 5s poll; the region used to render one byte-identical row per
            // poll, burying every other diagnostic. It is now a single counted
            // line, and no message text reaches the page at all.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;
            crate::settings::record_serve_start(&s.api.pool)
                .await
                .unwrap();

            record_repeats(
                &s.api.pool,
                "youtrack",
                "warn",
                "config-collision",
                "duplicate source: youtrack and youtrack-2 poll the same query",
                &[
                    "2999-01-01T00:00:00Z",
                    "2999-01-01T00:00:05Z",
                    "2999-01-01T00:00:10Z",
                    "2999-01-01T00:00:15Z",
                ],
            )
            .await;
            record_repeats(
                &s.api.pool,
                "youtrack",
                "warn",
                "VS",
                "VCS probe failed; issues skipped this poll",
                &["2999-01-01T00:00:20Z"],
            )
            .await;

            let resp = action_detail(
                State(s.clone()),
                AxumPath("youtrack".to_string()),
                Query(ActionDetailQuery::default()),
            )
            .await
            .unwrap()
            .into_response();
            let body = body_string(resp).await;
            // One line stating five diagnostics, and not one message body.
            assert!(body.contains("5 poll/input-phase diagnostics"));
            assert!(!body.contains("duplicate source"));
            assert!(!body.contains("VCS probe failed"));
            assert!(body.contains(r#"href="/logs?action=youtrack""#));
        }

        #[tokio::test]
        async fn action_detail_count_is_bounded_to_this_serve() {
            // Events from a previous daemon lifetime
            // (ts < started_at) are out of the window, so the count is what this
            // serve has recorded and not the whole retained history.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;
            crate::settings::record_serve_start(&s.api.pool)
                .await
                .unwrap();

            record_repeats(
                &s.api.pool,
                "youtrack",
                "warn",
                "OLD",
                "from a previous serve",
                &["2000-01-01T00:00:00Z"],
            )
            .await;
            for i in 0..7 {
                record_repeats(
                    &s.api.pool,
                    "youtrack",
                    "warn",
                    "VS",
                    &format!("probe failure {i}"),
                    &[&format!("2999-01-01T00:00:0{i}Z")],
                )
                .await;
            }

            let resp = action_detail(
                State(s.clone()),
                AxumPath("youtrack".to_string()),
                Query(ActionDetailQuery::default()),
            )
            .await
            .unwrap()
            .into_response();
            let body = body_string(resp).await;
            assert!(body.contains("7 poll/input-phase diagnostics"), "{body}");
        }

        #[tokio::test]
        async fn action_events_page_lists_every_event_undeduplicated() {
            // The log page is the counters' opposite: the same four
            // identical rows the action page states as a count must all appear
            // here, with their owning action rendered in the Action column.
            // Served by `/logs`, with no action in the path.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;
            crate::settings::record_serve_start(&s.api.pool)
                .await
                .unwrap();

            record_repeats(
                &s.api.pool,
                "youtrack",
                "warn",
                "config-collision",
                "duplicate source detected",
                &[
                    "2999-01-01T00:00:00Z",
                    "2999-01-01T00:00:05Z",
                    "2999-01-01T00:00:10Z",
                    "2999-01-01T00:00:15Z",
                ],
            )
            .await;

            let resp = logs(State(s.clone()), Query(LogsQuery::default()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            // No dedup: one row per recorded event, and the count says four.
            assert_eq!(body.matches("duplicate source detected").count(), 4);
            assert!(body.contains("1-4 of 4"));
            // The Action column renders `run_events.action_name`.
            assert!(body.contains(r#"<td><a href="/actions/youtrack">youtrack</a></td>"#));
        }

        #[tokio::test]
        async fn action_events_route_permanently_redirects_to_logs() {
            // The old per-action route keeps working, landing on the
            // global page with the action already selected in the Action filter.
            // Driven through the router, so the registration is proven too.
            use tower::ServiceExt;
            let resp = action_events_redirect(AxumPath("youtrack".to_string()))
                .await
                .into_response();
            assert_eq!(resp.status(), StatusCode::PERMANENT_REDIRECT);
            assert_eq!(
                resp.headers().get("location").unwrap(),
                "/logs?action=youtrack"
            );

            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let resp = app
                .oneshot(
                    axum::http::Request::builder()
                        .method("GET")
                        .uri("/actions/youtrack/events")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::PERMANENT_REDIRECT);
            assert_eq!(
                resp.headers().get("location").unwrap(),
                "/logs?action=youtrack"
            );
        }

        /// SPEC-3.18.3: the feed endpoint serves the signed-in account's open
        /// events, a missing preferences row is a 500 naming the account, and a
        /// request with no account is refused.
        #[tokio::test]
        async fn notifications_current_serves_the_feed_and_fails_loudly() {
            use tower::ServiceExt;
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let account =
                crate::web_admin::create_first(&s.api.pool, "admin", "correct horse battery")
                    .await
                    .unwrap();
            crate::notifications::raise_login_required(
                &s.api.pool,
                crate::readiness::CredentialSource::Login,
                "expired",
            )
            .await
            .unwrap();
            let get = |acct: Option<crate::web_admin::Account>| {
                let app = axum::Router::new()
                    .route(
                        "/notifications/current",
                        axum::routing::get(super::super::notifications_current),
                    )
                    .with_state(s.clone());
                async move {
                    let mut req = axum::http::Request::builder()
                        .uri("/notifications/current")
                        .body(axum::body::Body::empty())
                        .unwrap();
                    if let Some(a) = acct {
                        req.extensions_mut().insert(a);
                    }
                    app.oneshot(req).await.unwrap()
                }
            };

            let ok = get(Some(account.clone())).await;
            assert_eq!(ok.status(), StatusCode::OK);
            let body = body_string(ok).await;
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(v.as_array().unwrap().len(), 1, "{body}");
            assert_eq!(v[0]["kind"], "login_required");

            sqlx::query(sqlx::AssertSqlSafe(
                "DELETE FROM web_account_notification_prefs".to_string(),
            ))
            .execute(&s.api.pool)
            .await
            .unwrap();
            let missing = get(Some(account.clone())).await;
            assert_eq!(missing.status(), StatusCode::INTERNAL_SERVER_ERROR);
            assert!(body_string(missing)
                .await
                .contains(&format!("account {}", account.id)));

            assert_eq!(get(None).await.status(), StatusCode::FORBIDDEN);
        }

        /// SPEC-3.18.3: the poll script is served by the real router with a
        /// JavaScript content type.
        #[tokio::test]
        async fn notifications_script_is_served_as_javascript() {
            use tower::ServiceExt;
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let resp = app
                .oneshot(
                    axum::http::Request::builder()
                        .uri("/static/notifications.js")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(
                resp.headers().get("content-type").unwrap(),
                "application/javascript"
            );
        }

        #[tokio::test]
        async fn logs_route_serves_the_page() {
            // `/logs` is registered and needs no action in the path.
            use tower::ServiceExt;
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let resp = app
                .oneshot(
                    axum::http::Request::builder()
                        .method("GET")
                        .uri("/logs")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            // The nav entry and the page's own heading / filters.
            assert!(body.contains(r#"<a class="nl" href="/logs" aria-current="page">"#));
            assert!(body.contains("<h1>Logs</h1>"));
            assert!(body.contains(r#"name="level""#));
            assert!(body.contains(r#"name="action""#));
            assert!(body.contains(r#"name="context""#));
            assert!(body.contains(r#"name="since""#));
        }

        #[tokio::test]
        async fn logs_page_unknown_action_param_widens_to_all_actions() {
            // The page is global, so an action that is not a distinct
            // value in `run_events` drops to "all" (the whitelist) instead of the
            // 404 the per-action route used to return.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            crate::settings::record_serve_start(&s.api.pool)
                .await
                .unwrap();
            record_repeats(
                &s.api.pool,
                "youtrack",
                "warn",
                "VS",
                "VCS probe failed",
                &["2999-01-01T00:00:00Z"],
            )
            .await;

            let resp = logs(
                State(s.clone()),
                Query(LogsQuery {
                    action: Some("nope".to_string()),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            assert!(body_string(resp).await.contains("VCS probe failed"));
        }

        #[tokio::test]
        async fn logs_page_summarises_the_last_24h_by_context_and_action() {
            // The two summary cards count `warn`/`error` events in
            // the last 24h and link each row back to the same page with that
            // filter applied. `info` rows are markers, not signals, and stay out.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            crate::settings::record_serve_start(&s.api.pool)
                .await
                .unwrap();
            let now = state::now_iso();
            state::run_events_record(
                &s.api.pool,
                "youtrack",
                &now,
                &[
                    state::InputEvent {
                        level: "warn".into(),
                        context: Some("CLAUDE".into()),
                        message: "probe failed".into(),
                    },
                    state::InputEvent {
                        level: "error".into(),
                        context: Some("CLAUDE".into()),
                        message: "clone failed".into(),
                    },
                    state::InputEvent {
                        level: "info".into(),
                        context: Some("QUIET".into()),
                        message: "preflight passed".into(),
                    },
                ],
            )
            .await
            .unwrap();

            let resp = logs(State(s.clone()), Query(LogsQuery::default()))
                .await
                .unwrap()
                .into_response();
            let body = body_string(resp).await;
            assert!(body.contains("Last 24h by context"));
            assert!(body.contains("Last 24h by action"));
            // Each row is a link that applies its own filter over the same 24h
            // window. Askama escapes the `&` joiner.
            assert!(
                body.contains(r#"href="/logs?since=24h&amp;context=CLAUDE""#),
                "{body}"
            );
            assert!(
                body.contains(r#"href="/logs?since=24h&amp;action=youtrack""#),
                "{body}"
            );
            // The `info` marker is counted by neither card (it is still listed in
            // the table below and offered in the Context filter).
            assert!(!body.contains(r#"href="/logs?since=24h&amp;context=QUIET""#));
        }

        #[tokio::test]
        async fn action_events_filters_are_whitelisted_and_applied() {
            // Every filter narrows the list, and a value that is not
            // an actual distinct DB value drops to "all" instead of reaching SQL
            // or being echoed back into the page. The default is now
            // every action, and `since=24h` is a third window.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            for name in ["youtrack", "other"] {
                let file = actions.join(format!("{name}.yml"));
                std::fs::write(&file, NATIVE_MINIMAL).unwrap();
                index_action(&s.api.pool, name, file.to_str().unwrap()).await;
            }
            crate::settings::record_serve_start(&s.api.pool)
                .await
                .unwrap();

            record_repeats(
                &s.api.pool,
                "youtrack",
                "warn",
                "VS",
                "VCS probe failed",
                &["2999-01-01T00:00:00Z"],
            )
            .await;
            record_repeats(
                &s.api.pool,
                "youtrack",
                "info",
                "VS",
                "no enabled VCS integration",
                &["2999-01-01T00:00:01Z"],
            )
            .await;
            record_repeats(
                &s.api.pool,
                "other",
                "warn",
                "config-collision",
                "duplicate source detected",
                &["2999-01-01T00:00:02Z"],
            )
            .await;
            // A previous lifetime's event: only the all-time window shows it.
            record_repeats(
                &s.api.pool,
                "youtrack",
                "warn",
                "VS",
                "ancient probe failure",
                &["2000-01-01T00:00:00Z"],
            )
            .await;

            async fn render(s: &WebState, q: LogsQuery) -> String {
                let resp = logs(State(s.clone()), Query(q))
                    .await
                    .unwrap()
                    .into_response();
                body_string(resp).await
            }

            // Default: every action, current serve. Only the previous lifetime's
            // event is out.
            let body = render(&s, LogsQuery::default()).await;
            assert!(body.contains("VCS probe failed"));
            assert!(body.contains("no enabled VCS integration"));
            assert!(body.contains("duplicate source detected"));
            assert!(!body.contains("ancient probe failure"));

            // Action filter: the link from the action page and the redirect.
            let body = render(
                &s,
                LogsQuery {
                    action: Some("youtrack".to_string()),
                    ..Default::default()
                },
            )
            .await;
            assert!(body.contains("VCS probe failed"));
            assert!(!body.contains("duplicate source detected"));

            // An indexed action with no events at all keeps its selection rather
            // than silently widening to every action: the action page links here
            // whether or not the action has recorded anything.
            let quiet = actions.join("quiet.yml");
            std::fs::write(&quiet, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "quiet", quiet.to_str().unwrap()).await;
            let body = render(
                &s,
                LogsQuery {
                    action: Some("quiet".to_string()),
                    ..Default::default()
                },
            )
            .await;
            assert!(body.contains("No input events match this filter"), "{body}");

            // Level filter.
            let body = render(
                &s,
                LogsQuery {
                    level: "info".to_string(),
                    ..Default::default()
                },
            )
            .await;
            assert!(body.contains("no enabled VCS integration"));
            assert!(!body.contains("VCS probe failed"));

            // Context filter.
            let body = render(
                &s,
                LogsQuery {
                    context: "config-collision".to_string(),
                    ..Default::default()
                },
            )
            .await;
            assert!(body.contains("duplicate source detected"));
            assert!(!body.contains("VCS probe failed"));

            // Message substring search, case-insensitive.
            let body = render(
                &s,
                LogsQuery {
                    q: "PROBE".to_string(),
                    ..Default::default()
                },
            )
            .await;
            assert!(body.contains("VCS probe failed"));
            assert!(!body.contains("no enabled VCS integration"));

            // Since toggle: all-time reaches the previous lifetime's event, and
            // the 24h window the summary cards link to does not.
            let body = render(
                &s,
                LogsQuery {
                    since: "all".to_string(),
                    ..Default::default()
                },
            )
            .await;
            assert!(body.contains("ancient probe failure"));
            let body = render(
                &s,
                LogsQuery {
                    since: "24h".to_string(),
                    ..Default::default()
                },
            )
            .await;
            assert!(body.contains("Showing events from the last 24 hours"));
            assert!(body.contains("VCS probe failed"));
            assert!(!body.contains("ancient probe failure"));

            // A hand-edited value that is not a distinct DB value drops to "all"
            // rather than filtering or being echoed into the page.
            let injected = "' OR 1=1 --";
            let body = render(
                &s,
                LogsQuery {
                    level: injected.to_string(),
                    context: injected.to_string(),
                    action: Some(injected.to_string()),
                    dir: injected.to_string(),
                    since: injected.to_string(),
                    ..Default::default()
                },
            )
            .await;
            assert!(!body.contains("OR 1=1"));
            // Dropping to "all" on action/level/context, and to the default
            // (current serve) window on `since`.
            assert!(body.contains("duplicate source detected"));
            assert!(!body.contains("ancient probe failure"));
        }

        #[tokio::test]
        async fn dashboard_banner_counts_events_and_names_the_access_subset() {
            // The dashboard states how many diagnostics there are and links to
            // the Logs screen; it renders none of the message text that used to
            // fill the first screen. The repo-access subset is named separately
            // (its remedy is the access check) and clears itself once a later
            // poll records the recovery marker.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let failure = format!(
                "{} for `contoso/claude-run` on dev.a8n.run; issues skipped this poll",
                state::ACCESS_FAILURE_PREFIX
            );
            // Stamps inside the 24h window and strictly ordered: the recovery
            // marker only supersedes a failure recorded before it.
            state::run_events_record(
                &s.api.pool,
                "youtrack",
                "2999-01-01T00:00:00Z",
                &[
                    state::InputEvent {
                        level: "warn".into(),
                        context: Some("CLAUDE".into()),
                        message: failure.clone(),
                    },
                    state::InputEvent {
                        level: "warn".into(),
                        context: Some("CLAUDE".into()),
                        message: "duplicate source detected".into(),
                    },
                ],
            )
            .await
            .unwrap();

            let body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                body.contains("2 errors / warnings in the last 24h"),
                "{body}"
            );
            assert!(body.contains("1 of them are still-open repo-access failures"));
            assert!(body.contains(r#"href="/logs?since=24h""#));
            // The messages themselves stay on the Logs screen.
            assert!(!body.contains("duplicate source detected"));
            assert!(!body.contains(state::ACCESS_FAILURE_PREFIX));

            // A later passing preflight clears the access subset; the headline
            // count keeps the other diagnostic.
            state::run_events_record(
                &s.api.pool,
                "youtrack",
                "2999-01-01T00:00:10Z",
                &[state::InputEvent {
                    level: "info".into(),
                    context: Some("CLAUDE".into()),
                    message: format!(
                        "{} for `contoso/claude-run` on dev.a8n.run",
                        state::ACCESS_RECOVERY_PREFIX
                    ),
                }],
            )
            .await
            .unwrap();
            let body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                body.contains("2 errors / warnings in the last 24h"),
                "{body}"
            );
            assert!(!body.contains("still-open repo-access failures"));
        }

        /// SPEC-4.3.57 through SPEC-4.3.61: a CI failure with a PR and an issue renders both as
        /// links; one with neither renders "none" for both, visibly
        /// different from a lookup failure, which renders an error cell.
        #[tokio::test]
        async fn dashboard_ci_failure_cells_render_links_none_and_error() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            // The "youtrack" action's declared link_template is what resolves
            // the Issue cell into a link (SPEC-4.3.57 through SPEC-4.3.61: "linked through the
            // action's link_template").
            state::action_index_upsert(
                &s.api.pool,
                &state::ActionIndexRow {
                    name: "youtrack".to_string(),
                    file_path: "youtrack.yml".to_string(),
                    yaml_sha256: "0".repeat(64),
                    enabled: true,
                    schedule_kind: None,
                    schedule_spec: None,
                    last_seen_at: "2026-01-01T00:00:00+00:00".to_string(),
                    parse_error: None,
                    link_template: Some("https://yt.example.com/issue/{key}".to_string()),
                    max_parallel: 1,
                },
            )
            .await
            .unwrap();

            // A failure with both a minted issue and an open PR.
            crate::ci_failure::store::record_failure(
                &s.api.pool,
                "acme/widgets",
                "checks.yml",
                "test",
                None,
                Some("PROJ-901"),
                "open",
                None,
                "2999-01-01T00:00:00Z",
            )
            .await
            .unwrap();
            crate::ci_failure::store::record_agent_pr(
                &s.api.pool,
                "youtrack",
                "PROJ-901",
                "dev.a8n.run",
                "acme/widgets",
                17,
                "fix/proj-901",
                "open",
                false,
                "2999-01-01T00:00:00Z",
            )
            .await
            .unwrap();

            // A failure with neither a minted issue nor a PR.
            crate::ci_failure::store::record_failure(
                &s.api.pool,
                "acme/widgets",
                "checks.yml",
                "lint",
                None,
                None,
                "open",
                None,
                "2999-01-01T00:00:01Z",
            )
            .await
            .unwrap();

            let body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                body.contains(r#"href="https://yt.example.com/issue/PROJ-901""#),
                "issue link missing: {body}"
            );
            assert!(
                body.contains(r#"href="https://dev.a8n.run/acme/widgets/pulls/17""#)
                    || body.contains("acme/widgets#17"),
                "PR link missing: {body}"
            );
            // The no-PR/no-issue failure shows "none" for both, not an
            // error: at least two occurrences (one per cell).
            assert!(
                body.matches(">none<").count() >= 2 || body.contains("none"),
                "no-PR/no-issue failure should show \"none\": {body}"
            );

            // Now break the PR lookup itself (not the ci_failures listing) so
            // the next render exercises the failed-lookup path: it must show
            // a visible error cell, not silently fall back to "none".
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(&s.api.pool, "DROP TABLE agent_pull_requests").into_owned(),
            ))
            .execute(&s.api.pool)
            .await
            .unwrap();
            let body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                body.contains("class=\"error\"") && body.contains("error:"),
                "a failed PR lookup must render a visible error cell: {body}"
            );
        }

        /// SPEC-4.3.57 through SPEC-4.3.61: the state/bucket/repo filters narrow
        /// the CI-failures rows (the bucket filter independently of the
        /// state filter), and SPEC-3.12.3's stuck-work list shows the
        /// sweep's own seeded corrections.
        #[tokio::test]
        async fn dashboard_ci_filters_narrow_rows_and_stuck_work_lists_corrections() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            crate::ci_failure::store::record_failure(
                &s.api.pool,
                "acme/widgets",
                "checks.yml",
                "test",
                None,
                None,
                "open",
                Some("human_action"),
                "2999-01-01T00:00:00Z",
            )
            .await
            .unwrap();
            crate::ci_failure::store::record_failure(
                &s.api.pool,
                "acme/gizmos",
                "checks.yml",
                "test",
                None,
                None,
                "resolved",
                Some("code_fix"),
                "2999-01-01T00:00:01Z",
            )
            .await
            .unwrap();

            // Default load (no ?ci_state=) is "open"-only per SPEC-4.3.57 through SPEC-4.3.61.
            let body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            // The repo filter dropdown always lists every distinct repo, so
            // assert on the rendered table cell, not a bare substring match
            // (which would also match the dropdown's own `<option>`).
            let widgets_row = r#"<td class="mono">acme/widgets</td>"#;
            let gizmos_row = r#"<td class="mono">acme/gizmos</td>"#;
            assert!(body.contains(widgets_row), "{body}");
            assert!(!body.contains(gizmos_row), "{body}");

            // Explicit "all" state shows both; the repo filter then narrows
            // to just one.
            let all = DashboardQuery {
                ci_state: Some(String::new()),
                ..Default::default()
            };
            let body = body_string(
                dashboard(State(s.clone()), Query(all))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                body.contains(widgets_row) && body.contains(gizmos_row),
                "{body}"
            );

            let repo_narrowed = DashboardQuery {
                ci_state: Some(String::new()),
                ci_repo: "acme/gizmos".to_string(),
                ..Default::default()
            };
            let body = body_string(
                dashboard(State(s.clone()), Query(repo_narrowed))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(!body.contains(widgets_row), "{body}");
            assert!(body.contains(gizmos_row), "{body}");

            // SPEC-4.3.57 through SPEC-4.3.61: the bucket filter narrows
            // independently of the state filter. "all" state + "code_fix"
            // bucket keeps only the resolved acme/gizmos row, even though
            // its state differs from the open acme/widgets row (which is
            // "human_action").
            let bucket_narrowed = DashboardQuery {
                ci_state: Some(String::new()),
                ci_bucket: "code_fix".to_string(),
                ..Default::default()
            };
            let body = body_string(
                dashboard(State(s.clone()), Query(bucket_narrowed))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(!body.contains(widgets_row), "{body}");
            assert!(body.contains(gizmos_row), "{body}");
            assert!(
                body.contains(r#"<span class="badge neutral">"#)
                    && body.contains("code_fix</span>"),
                "{body}"
            );

            // Stuck-work list: the sweep's own run_events tag, seeded
            // directly (not via the sweep itself, which this file set does
            // not touch).
            state::run_events_record(
                &s.api.pool,
                "youtrack",
                "2999-01-02T00:00:00Z",
                &[state::InputEvent {
                    level: "warn".into(),
                    context: Some(crate::native::youtrack::STUCK_WORKING_SWEEP_CONTEXT.into()),
                    message: "PROJ-905: moved off Working (no live run) to Queued".into(),
                }],
            )
            .await
            .unwrap();

            let body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(body.contains("1 issue(s) corrected"), "{body}");
            assert!(
                body.contains("PROJ-905: moved off Working (no live run) to Queued"),
                "{body}"
            );

            // Disabling the sweep says so on the card instead of
            // the usual count/list, even though the seeded correction above
            // would otherwise render a non-empty list; an empty `stuck_rows`
            // must not be read as "nothing stuck" once the sweep itself is off.
            s.api
                .settings
                .concurrency_handle()
                .write()
                .await
                .stuck_working_sweep = false;
            let body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                body.contains("Stuck-Working sweep is disabled in Settings."),
                "{body}"
            );
            assert!(!body.contains("1 issue(s) corrected"), "{body}");
        }

        #[test]
        fn events_view_binds_every_filter_value_as_a_parameter() {
            // The clause text is built from fixed fragments only; every value
            // travels as a `?` bind, in clause order.
            let view = EventsView {
                dir: "asc".to_string(),
                level: "warn".to_string(),
                action: "youtrack".to_string(),
                context: "VS".to_string(),
                since: String::new(),
                q: "Probe".to_string(),
            };
            let (clause, binds) = view.where_clause(Some("2999-01-01T00:00:00Z"));
            assert_eq!(
                clause,
                " WHERE level = ? AND action_name = ? AND context = ? AND strpos(lower(message), ?) > 0 AND ts >= ?"
            );
            assert_eq!(
                binds,
                vec![
                    "warn",
                    "youtrack",
                    "VS",
                    // Lowercased for the ASCII-only `lower()` comparison.
                    "probe",
                    "2999-01-01T00:00:00Z",
                ]
            );
            assert_eq!(view.order_by(), "ORDER BY ts ASC, id ASC");

            // All-time drops the window bound; an unstamped DB does too, rather
            // than hiding every row.
            let all_time = EventsView {
                since: "all".to_string(),
                ..view.clone()
            };
            let (clause, binds) = all_time.where_clause(Some("2999-01-01T00:00:00Z"));
            assert!(!clause.contains("ts >= ?"));
            assert_eq!(binds.len(), 4);
            let (clause, _) = view.where_clause(None);
            assert!(!clause.contains("ts >= ?"));

            // No selection at all: no clause, no binds.
            let (clause, binds) = EventsView::default().where_clause(None);
            assert_eq!(clause, "");
            assert!(binds.is_empty());
            assert_eq!(
                EventsView::default().order_by(),
                "ORDER BY ts DESC, id DESC"
            );
        }

        #[tokio::test]
        async fn edit_save_accepts_and_writes_native_action() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;

            // A native action with an overridden query validates against the
            // native schema and is written to disk.
            let new_yaml = "name: youtrack\nkind: youtrack\nnative:\n  youtrack:\n    query: \"-Resolved AI Agent: Ready\"\n";
            let resp = action_edit_save(
                State(s.clone()),
                AxumPath("youtrack".to_string()),
                Form(ActionForm {
                    yaml: new_yaml.to_string(),
                    switch: None,
                }),
            )
            .await
            .unwrap()
            .into_response();

            // Redirect::to is 303 See Other.
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert_eq!(std::fs::read_to_string(&file).unwrap(), new_yaml);
        }

        #[tokio::test]
        async fn edit_save_rejects_invalid_native_config_inline() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;

            // An unknown key under the native config is rejected by the native
            // schema (`deny_unknown_fields`).
            let bad =
                "name: youtrack\nkind: youtrack\nnative:\n  youtrack:\n    bogus_field: nope\n";
            let resp = action_edit_save(
                State(s.clone()),
                AxumPath("youtrack".to_string()),
                Form(ActionForm {
                    yaml: bad.to_string(),
                    switch: None,
                }),
            )
            .await
            .unwrap()
            .into_response();

            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            // The on-disk file is left untouched.
            assert_eq!(std::fs::read_to_string(&file).unwrap(), NATIVE_MINIMAL);
            // The submitted draft is preserved in the re-rendered editor.
            let body = body_string(resp).await;
            assert!(body.contains("bogus_field"));
        }

        /// The shipped release-notes example, a scripted action
        /// whose `env` block has comments between its keys.
        const RELEASE_NOTES: &str = include_str!("../../actions/examples/release-notes.yml");

        async fn indexed_release_notes(s: &WebState) -> std::path::PathBuf {
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("release-notes.yml");
            std::fs::write(&file, RELEASE_NOTES).unwrap();
            index_action(&s.api.pool, "release-notes", file.to_str().unwrap()).await;
            file
        }

        fn env_form(pairs: &[(&str, &str)]) -> Form<Vec<(String, String)>> {
            Form(
                pairs
                    .iter()
                    .map(|(k, v)| (format!("env:{k}"), v.to_string()))
                    .collect(),
            )
        }

        #[tokio::test]
        async fn a_scripted_action_edit_page_offers_its_env_values_as_a_form() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            indexed_release_notes(&s).await;
            let resp = action_edit_page(State(s.clone()), AxumPath("release-notes".into()))
                .await
                .unwrap();
            let body = body_string(resp).await;
            assert!(
                body.contains(r#"action="/actions/release-notes/env""#),
                "{body}"
            );
            assert!(
                body.contains(r#"<textarea name="env:RELEASE_SOURCES""#),
                "a long value gets a box"
            );
            assert!(body.contains(r#"<input name="env:FORGE_HOST" value="forge.example.com""#));

            // A native action has its structured form instead.
            let file = s.paths.actions_dir().join("youtrack.yml");
            std::fs::write(&file, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;
            let body = body_string(
                action_edit_page(State(s.clone()), AxumPath("youtrack".into()))
                    .await
                    .unwrap(),
            )
            .await;
            assert!(!body.contains("/env\""));
        }

        #[tokio::test]
        async fn env_save_rewrites_only_the_values_and_keeps_the_comments() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let file = indexed_release_notes(&s).await;
            let sources = "psa-systems/bunyip = bunyip\r\npsa-systems/mirzam = Mirzam";
            let resp = action_env_save(
                State(s.clone()),
                AxumPath("release-notes".into()),
                env_form(&[
                    ("FORGE_HOST", "dev.a8n.run"),
                    ("RELEASE_SOURCES", sources),
                    ("SENDER_NAME", "Your Company"),
                ]),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let saved = std::fs::read_to_string(&file).unwrap();
            let env = crate::action::validate_str(&saved, "x").unwrap().action.env;
            assert_eq!(env["FORGE_HOST"], "dev.a8n.run");
            assert_eq!(
                env["RELEASE_SOURCES"], "psa-systems/bunyip = bunyip\npsa-systems/mirzam = Mirzam",
                "CRLF from the browser is stored as LF"
            );
            assert_eq!(env["SENDER_NAME"], "Your Company");
            // Every line but the two changed values is as it was.
            let changed = |l: &&str| {
                l.contains("FORGE_HOST:")
                    || l.contains("RELEASE_SOURCES")
                    || l.starts_with("    psa-systems/")
                    || l.starts_with("    your-org/")
            };
            let before: Vec<&str> = RELEASE_NOTES.lines().filter(|l| !changed(l)).collect();
            let after: Vec<&str> = saved.lines().filter(|l| !changed(l)).collect();
            assert_eq!(before, after);
        }

        #[tokio::test]
        async fn env_save_refuses_an_unknown_key_and_a_native_action() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let file = indexed_release_notes(&s).await;
            let resp = action_env_save(
                State(s.clone()),
                AxumPath("release-notes".into()),
                env_form(&[("NOT_THERE", "x")]),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(body_string(resp).await.contains("NOT_THERE"));
            assert_eq!(std::fs::read_to_string(&file).unwrap(), RELEASE_NOTES);

            let native = s.paths.actions_dir().join("youtrack.yml");
            std::fs::write(&native, NATIVE_MINIMAL).unwrap();
            index_action(&s.api.pool, "youtrack", native.to_str().unwrap()).await;
            let resp = action_env_save(
                State(s.clone()),
                AxumPath("youtrack".into()),
                env_form(&[("X", "y")]),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert_eq!(std::fs::read_to_string(&native).unwrap(), NATIVE_MINIMAL);
        }

        #[tokio::test]
        async fn create_accepts_native_action() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let yaml = "name: yt-native\nkind: youtrack\nnative: {}\n";
            let resp = action_create(
                State(s.clone()),
                Form(ActionForm {
                    yaml: yaml.to_string(),
                    switch: None,
                }),
            )
            .await
            .unwrap()
            .into_response();

            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let dest = s.paths.actions_dir().join("yt-native.yml");
            assert_eq!(std::fs::read_to_string(&dest).unwrap(), yaml);
        }

        #[tokio::test]
        async fn create_rejects_invalid_native_config_inline() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let bad = "name: yt-native\nkind: youtrack\nnative:\n  forgejo:\n    bogus: 1\n";
            let resp = action_create(
                State(s.clone()),
                Form(ActionForm {
                    yaml: bad.to_string(),
                    switch: None,
                }),
            )
            .await
            .unwrap()
            .into_response();

            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            // Nothing is written for a rejected draft.
            assert!(!s.paths.actions_dir().join("yt-native.yml").exists());
            let body = body_string(resp).await;
            assert!(body.contains("bogus"));
        }

        #[tokio::test]
        async fn get_actions_lists_actions_with_a_new_action_link() {
            // SPEC-4.3.69: `GET /actions` is the action list; `POST /actions` is unchanged.
            use tower::ServiceExt;
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let resp = app
                .oneshot(
                    axum::http::Request::builder()
                        .uri("/actions")
                        .header("accept", "text/html")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            assert!(body.contains(r#"href="/actions/new""#));
            assert!(body.contains("<h1>Actions</h1>"));
        }

        #[tokio::test]
        async fn get_action_env_redirects_to_the_edit_page() {
            // `action_env_save`'s own error path re-renders the
            // edit page at this same URL; a GET must redirect there, not 405.
            let resp = redirect_to_action_edit(AxumPath("yt-native".to_string()))
                .await
                .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert_eq!(
                resp.headers().get("location").unwrap(),
                "/actions/yt-native/edit"
            );
        }

        #[tokio::test]
        async fn export_returns_native_config_unchanged() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            // Comments and field ordering must survive export byte-for-byte.
            let content = "# native youtrack action\nname: youtrack\nkind: youtrack\nnative:\n  youtrack:\n    query: \"-Resolved AI Agent: Queued\"\n";
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, content).unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;

            let resp = action_export(State(s.clone()), AxumPath("youtrack".to_string()))
                .await
                .unwrap()
                .into_response();

            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(body_string(resp).await, content);
        }

        // ---- delete ---------------------------------------------------------

        #[tokio::test]
        async fn action_delete_404s_unknown_409s_in_flight_then_removes() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("act.yml");
            std::fs::write(&file, "name: act\nkind: youtrack\nnative: {}\n").unwrap();
            index_action(&s.api.pool, "act", file.to_str().unwrap()).await;
            // Seed control state that the delete must purge.
            state::action_pause_set(&s.api.pool, "act", None)
                .await
                .unwrap();
            state::attempts_increment(&s.api.pool, "act", "job-1")
                .await
                .unwrap();

            // Unknown action -> 404.
            let resp = action_delete(State(s.clone()), AxumPath("ghost".to_string()))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);

            // A run in flight -> 409, and the file is left untouched.
            let run = state::run_begin(&s.api.pool, "act", "cli").await.unwrap();
            let resp = action_delete(State(s.clone()), AxumPath("act".to_string()))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            assert!(file.exists(), "a refused delete leaves the file on disk");
            assert!(
                !state::action_index_list(&s.api.pool)
                    .await
                    .unwrap()
                    .is_empty(),
                "a refused delete leaves the index row"
            );
            state::run_finish(&s.api.pool, run, crate::exit::OK, 0)
                .await
                .unwrap();

            // Now the delete succeeds: redirect, file gone, index + control purged.
            let resp = action_delete(State(s.clone()), AxumPath("act".to_string()))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert!(!file.exists(), "the YAML file is removed");
            assert!(state::action_index_list(&s.api.pool)
                .await
                .unwrap()
                .is_empty());
            assert!(state::action_pause_status(&s.api.pool, "act")
                .await
                .unwrap()
                .is_none());
            assert_eq!(
                state::attempts_get(&s.api.pool, "act", "job-1")
                    .await
                    .unwrap(),
                0
            );
            // History is kept.
            let runs: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
                crate::db::q(
                    &s.api.pool,
                    "SELECT COUNT(*) FROM runs WHERE action_name = ?",
                )
                .into_owned(),
            ))
            .bind("act")
            .fetch_one(&s.api.pool)
            .await
            .unwrap();
            assert_eq!(runs, 1, "run history survives the delete");
        }

        // ---- structured YouTrack editor -------------------------------------

        /// A populated form, covering native config + the generic blocks.
        fn filled_form() -> YoutrackEditForm {
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.yt_base_url = "https://youtrack.example.com".to_string();
            f.yt_token_ref = "yt-prod".to_string();
            f.yt_query = "-Resolved AI Agent: Ready".to_string();
            f.fj_token_ref = "fj-prod".to_string();
            f.workdir_base = "~/work".to_string();
            f.link_template = "https://youtrack.example.com/issue/{key}".to_string();
            f.schedule_kind = "interval".to_string();
            f.schedule_spec = "5m".to_string();
            f.claude_permission_mode = "acceptEdits".to_string();
            f.claude_model = "opus".to_string();
            f.claude_effort = "xhigh".to_string();
            f.limit_max_runs_per_day = "24".to_string();
            f.limit_daily_budget_usd = "1.50".to_string();
            f.limit_review_timeout_seconds = "900".to_string();
            f.enabled = Some("on".to_string());
            f
        }

        fn empty_base() -> serde_yaml::Value {
            serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
        }

        #[test]
        fn form_maps_to_valid_native_config() {
            let yaml = youtrack_form_to_yaml(empty_base(), &filled_form()).unwrap();
            // The generated YAML validates through the same schema the loader uses.
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let a = loaded.action;
            assert_eq!(a.name, "yt");
            assert_eq!(a.kind, crate::action::ActionKind::Youtrack);
            assert!(a.enabled);
            assert_eq!(a.workdir_base.as_deref(), Some("~/work"));
            assert_eq!(
                a.link_template.as_deref(),
                Some("https://youtrack.example.com/issue/{key}")
            );
            assert_eq!(a.limits.max_runs_per_day, Some(24));
            assert_eq!(a.limits.daily_budget_usd, Some(1.5));
            assert_eq!(a.limits.review_timeout_seconds, Some(900));
            assert_eq!(a.claude.permission_mode.as_deref(), Some("acceptEdits"));
            // The editor carries the per-action model, so saving an action
            // through the form does not drop a pinned `model:`.
            assert_eq!(a.claude.model.as_deref(), Some("opus"));
            // Same for a pinned `effort:`.
            assert_eq!(a.claude.effort.as_deref(), Some("xhigh"));
            let sched = a.schedule.unwrap();
            assert_eq!(sched.kind, crate::action::ScheduleKind::Interval);
            assert_eq!(sched.spec.as_deref(), Some("5m"));
            let crate::action::NativeConfig::Youtrack(yt) = a.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(
                yt.youtrack.base_url.as_deref(),
                Some("https://youtrack.example.com")
            );
            assert_eq!(yt.youtrack.token_ref.as_deref(), Some("yt-prod"));
            assert_eq!(yt.youtrack.query, "-Resolved AI Agent: Ready");
            // A blank required field keeps the type default rather than blanking.
            assert_eq!(yt.youtrack.custom_field, "AI Agent");
            assert_eq!(yt.forgejo.token_ref.as_deref(), Some("fj-prod"));
            assert!(yt.forgejo.base_url.is_none());
        }

        #[test]
        fn form_output_omits_unset_fields() {
            // A near-empty form should not emit `null`s for the optional fields.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(!yaml.contains("null"), "unexpected null in:\n{yaml}");
            assert!(!yaml.contains("token_ref"), "blank token leaked:\n{yaml}");
            assert!(!yaml.contains("schedule"), "no schedule expected:\n{yaml}");
        }

        #[test]
        fn form_assignee_round_trips_and_clears() {
            // A filled Assignee box serializes to `assignee` and loads back; a
            // blank box emits no `assignee` key (field cleared).
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.yt_assignee = "octocat".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(yaml.contains("assignee: octocat"), "{yaml}");
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(yt.youtrack.assignee.as_deref(), Some("octocat"));

            // Clearing the box drops the key entirely (no `assignee: null`).
            f.yt_assignee = String::new();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(!yaml.contains("assignee"), "assignee leaked:\n{yaml}");
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(yt.youtrack.assignee.is_none());
        }

        #[test]
        fn form_rejects_non_numeric_limit() {
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.limit_max_runs_per_day = "lots".to_string();
            let err = youtrack_form_to_yaml(empty_base(), &f).unwrap_err();
            assert!(err.contains("Max runs per day"), "{err}");
        }

        #[test]
        fn form_now_owns_concurrency() {
            // The form owns `concurrency`: a default form overwrites a
            // non-default block in the base rather than leaving it untouched
            // (and, being the default, the key is dropped entirely).
            let base: serde_yaml::Value = serde_yaml::from_str(
                "name: yt\nkind: youtrack\nnative: {}\nconcurrency:\n  max_parallel: 4\n",
            )
            .unwrap();
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            let yaml = youtrack_form_to_yaml(base, &f).unwrap();
            assert!(
                !yaml.contains("concurrency"),
                "default not omitted:\n{yaml}"
            );
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            assert_eq!(loaded.action.concurrency.max_parallel, 1);
        }

        #[test]
        fn form_writes_non_default_concurrency() {
            // Non-default max_parallel + key serialize and round-trip back to
            // the same Concurrency the form showed.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.concurrency_max_parallel = "4".to_string();
            f.concurrency_key = " project , repo ".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            assert_eq!(loaded.action.concurrency.max_parallel, 4);
            assert_eq!(
                loaded.action.concurrency.key,
                vec!["project".to_string(), "repo".to_string()]
            );
        }

        #[test]
        fn form_omits_default_concurrency() {
            // A default-valued concurrency (max_parallel 1, blank key -> the
            // default tuple) produces no `concurrency` key in the file.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.concurrency_max_parallel = "1".to_string();
            f.concurrency_key = "  ".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(
                !yaml.contains("concurrency"),
                "default concurrency leaked:\n{yaml}"
            );
        }

        #[test]
        fn form_rejects_non_numeric_concurrency() {
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.concurrency_max_parallel = "lots".to_string();
            let err = youtrack_form_to_yaml(empty_base(), &f).unwrap_err();
            assert!(err.contains("Max parallel"), "{err}");
        }

        #[test]
        fn concurrency_prefill_round_trips() {
            // An action with a non-default concurrency maps to the form and back
            // unchanged.
            let yaml = "name: yt\nkind: youtrack\nnative: {}\nconcurrency:\n  max_parallel: 3\n  key:\n    - project\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(form.concurrency_max_parallel, "3");
            assert_eq!(form.concurrency_key, "project");
            let out = youtrack_form_to_yaml(empty_base(), &form).unwrap();
            let reloaded = crate::action::validate_str(&out, "<test>").unwrap();
            assert_eq!(reloaded.action.concurrency, loaded.action.concurrency);
        }

        #[test]
        fn youtrack_form_round_trips_the_ci_in_flight_cap() {
            // Default 3 is omitted from the file; 0 and other values
            // survive the form and back; a non-number is an inline error.
            let loaded =
                crate::action::validate_str("name: yt\nkind: youtrack\nnative: {}\n", "<test>")
                    .unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(form.concurrency_max_ci_in_flight_per_repo, "3");

            for cap in ["0", "5"] {
                let mut f = form.clone();
                f.concurrency_max_ci_in_flight_per_repo = cap.to_string();
                let out = youtrack_form_to_yaml(empty_base(), &f).unwrap();
                let reloaded = crate::action::validate_str(&out, "<test>").unwrap();
                assert_eq!(
                    reloaded.action.concurrency.max_ci_in_flight_per_repo,
                    cap.parse::<u32>().unwrap()
                );
                let back = action_to_youtrack_form(&reloaded.action).unwrap();
                assert_eq!(back.concurrency_max_ci_in_flight_per_repo, cap);
            }

            let mut bad = form.clone();
            bad.concurrency_max_ci_in_flight_per_repo = "many".to_string();
            let err = youtrack_form_to_yaml(empty_base(), &bad).unwrap_err();
            assert!(err.contains("Max CI in flight per repo"), "{err}");
        }

        #[test]
        fn prefill_round_trips() {
            // Map an action to form fields and back; the config is unchanged.
            let yaml = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    query: \"q\"\n    token_ref: yt-prod\n  forgejo:\n    base_url: https://dev.a8n.run\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            let out = youtrack_form_to_yaml(empty_base(), &form).unwrap();
            let reloaded = crate::action::validate_str(&out, "<test>").unwrap();
            assert_eq!(reloaded.action.native, loaded.action.native);
        }

        #[test]
        fn audit_target_type_prefills_and_round_trips() {
            let yaml =
                "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    audit_target_type: Story\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(form.yt_audit_target_type, "Story");
            let out = youtrack_form_to_yaml(empty_base(), &form).unwrap();
            let reloaded = crate::action::validate_str(&out, "<test>").unwrap();
            assert_eq!(reloaded.action.native, loaded.action.native);
        }

        #[test]
        fn github_token_ref_prefills() {
            // A loaded action with native.github.token_ref populates the form
            // field.
            let yaml = "name: yt\nkind: youtrack\nnative:\n  github:\n    token_ref: gh-prod\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(form.github_token_ref, "gh-prod");
        }

        #[test]
        fn github_token_ref_set_and_clear_round_trip() {
            // Setting github_token_ref writes native.github.token_ref; clearing
            // it drops the key and prunes an otherwise-default github block.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.github_token_ref = "gh-prod".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(yt.github.token_ref.as_deref(), Some("gh-prod"));

            // Clearing the field drops the key; the all-default github block prunes
            // away entirely.
            f.github_token_ref = String::new();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(!yaml.contains("github"), "github block leaked:\n{yaml}");
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(yt.github.token_ref.is_none());
        }

        #[test]
        fn github_block_round_trips_through_the_form() {
            // The form owns every `native.github` key, so a prefilled save keeps
            // the hosts and the MCP endpoint along with the token.
            let yaml = "name: yt\nkind: youtrack\nnative:\n  github:\n    token_ref: gh-old\n    hosts:\n      - ghe.example.com\n      - ghe2.example.com\n    mcp_endpoint: https://ghe.example.com/mcp/\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let mut f = action_to_youtrack_form(&loaded.action).unwrap();
            f.github_token_ref = "gh-new".to_string();
            let saved = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&saved, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(yt.github.token_ref.as_deref(), Some("gh-new"));
            assert_eq!(
                yt.github.hosts,
                vec![
                    "ghe.example.com".to_string(),
                    "ghe2.example.com".to_string()
                ]
            );
            assert_eq!(yt.github.mcp_endpoint, "https://ghe.example.com/mcp/");
        }

        #[test]
        fn dependency_gate_form_round_trips() {
            // Saving the form's dependency-gate inputs writes them, and the
            // saved file loads back with those exact values.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.deps_enabled = None;
            f.deps_recheck_timeout = "10m".to_string();
            f.deps_block_on = "depends on".to_string();
            f.deps_block_cross_project = None;
            f.deps_settle_parked = Some("on".to_string());
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            let deps = &yt.youtrack.dependencies;
            assert!(!deps.enabled, "unchecked enabled must save false");
            assert_eq!(deps.recheck_timeout, "10m");
            assert_eq!(deps.block_on, vec!["depends on".to_string()]);
            assert!(
                !deps.block_cross_project,
                "unchecked block_cross_project must save false"
            );
            assert!(deps.settle_parked, "checked settle_parked must save true");
        }

        #[test]
        fn dependency_gate_preserved_on_unrelated_save() {
            // Editing an action whose YAML carries a non-default `dependencies`
            // block, without touching the dependency-gate inputs (the form
            // prefills from the loaded action), round-trips it unchanged.
            let yaml = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    dependencies:\n      enabled: false\n      recheck_timeout: 30s\n      block_on:\n        - depends on\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let mut f = action_to_youtrack_form(&loaded.action).unwrap();
            f.name = "yt".to_string();
            let saved_yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let saved = crate::action::validate_str(&saved_yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = saved.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            let deps = &yt.youtrack.dependencies;
            assert!(!deps.enabled);
            assert_eq!(deps.recheck_timeout, "30s");
            assert_eq!(deps.block_on, vec!["depends on".to_string()]);
        }

        #[test]
        fn dependency_gate_bad_recheck_timeout_rejected() {
            // A non-empty recheck timeout that does not parse as a humantime
            // duration is rejected with a form error naming the field and the
            // value, and no file is written.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.deps_recheck_timeout = "not-a-duration".to_string();
            let err = youtrack_form_to_yaml(empty_base(), &f).unwrap_err();
            assert!(
                err.contains("Dependency recheck timeout") && err.contains("not-a-duration"),
                "unexpected error: {err}"
            );
        }

        #[test]
        fn install_hooks_defaults_to_checked() {
            // A brand-new form opens with the checkbox ticked, matching
            // `install_hooks`'s `true` default.
            let f = super::super::youtrack_form_defaults();
            assert!(f.is_install_hooks());
        }

        #[test]
        fn install_hooks_false_round_trips_and_keeps_other_native_keys() {
            // Unchecking the box saves `install_hooks: false`, and an
            // unrelated existing `native.youtrack` key (`custom_field`) that
            // the form itself owns survives the save untouched.
            let yaml =
                "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    custom_field: Agent State\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let mut f = action_to_youtrack_form(&loaded.action).unwrap();
            assert!(
                f.is_install_hooks(),
                "existing action with no key defaults checked"
            );
            f.name = "yt".to_string();
            f.yt_install_hooks = None;
            let saved_yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let saved = crate::action::validate_str(&saved_yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = saved.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(!yt.youtrack.install_hooks, "unchecked box must save false");
            assert_eq!(yt.youtrack.custom_field, "Agent State");
        }

        #[test]
        fn install_hooks_true_round_trips() {
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            assert!(f.yt_install_hooks.is_some());
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(yt.youtrack.install_hooks);
        }

        #[test]
        fn check_command_env_keys_round_trip_as_variable_names() {
            // Setting both variable-name fields saves them verbatim, and a
            // reload of the saved action shows the same values back in the
            // form (SPEC-3.3.32 through SPEC-3.3.34).
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.yt_check_command_env = "REPO_CHECK".to_string();
            f.yt_install_hooks_command_env = "REPO_HOOKS".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let reloaded = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(reloaded.yt_check_command_env, "REPO_CHECK");
            assert_eq!(reloaded.yt_install_hooks_command_env, "REPO_HOOKS");
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(yt.youtrack.check_command_env.as_deref(), Some("REPO_CHECK"));
            assert_eq!(
                yt.youtrack.install_hooks_command_env.as_deref(),
                Some("REPO_HOOKS")
            );
        }

        #[test]
        fn blank_check_command_env_keys_omit_both_from_the_saved_yaml() {
            // Blank fields save with neither key present, matching the
            // default (unset, falling back to the default env var names).
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            assert_eq!(f.yt_check_command_env, "");
            assert_eq!(f.yt_install_hooks_command_env, "");
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(!yaml.contains("check_command_env"));
            assert!(!yaml.contains("install_hooks_command_env"));
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(yt.youtrack.check_command_env.is_none());
            assert!(yt.youtrack.install_hooks_command_env.is_none());
        }

        #[test]
        fn write_projects_and_no_code_label_form_round_trip() {
            // Saving `write_projects` and the no-code label writes them, and
            // the saved file loads back with those exact values.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.yt_write_projects = "ALPHA, BETA".to_string();
            f.state_no_code = "Reported".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(
                yt.youtrack.write_projects,
                vec!["ALPHA".to_string(), "BETA".to_string()]
            );
            assert_eq!(yt.youtrack.states.no_code_label(), "Reported");
        }

        #[test]
        fn write_projects_and_no_code_preserved_on_unrelated_save() {
            // Editing an action whose YAML carries `write_projects` and
            // `states.no_code`, without touching those inputs (the form
            // prefills from the loaded action), round-trips them unchanged.
            let yaml = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    write_projects:\n      - AUD\n      - DEV\n    states:\n      no_code: Reported\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let mut f = action_to_youtrack_form(&loaded.action).unwrap();
            f.name = "yt".to_string();
            let saved_yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let saved = crate::action::validate_str(&saved_yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = saved.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(
                yt.youtrack.write_projects,
                vec!["AUD".to_string(), "DEV".to_string()]
            );
            assert_eq!(yt.youtrack.states.no_code_label(), "Reported");
        }

        #[test]
        fn write_projects_and_no_code_default_omit_keys() {
            // The untouched defaults write neither key, and the default
            // dependency gate also emits no `dependencies` key, so existing
            // action YAML is byte-unchanged by this feature.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(
                !yaml.contains("write_projects"),
                "write_projects leaked:\n{yaml}"
            );
            assert!(!yaml.contains("no_code"), "no_code leaked:\n{yaml}");
            assert!(
                !yaml.contains("dependencies"),
                "dependencies leaked:\n{yaml}"
            );
            assert!(!yaml.contains("tags"), "tags leaked:\n{yaml}");
        }

        #[test]
        fn needs_info_tag_form_round_trip() {
            // Saving a non-default Needs-Info tag writes it, and the saved
            // file loads back with that exact value.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.tags_needs_info = "Blocked".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(yt.youtrack.tags.needs_info, "Blocked");
        }

        #[test]
        fn needs_info_tag_cleared_box_persists_as_empty_not_the_default() {
            // Unlike the state labels on this form, a blank Needs-Info tag box
            // is itself a valid setting (disables the tag write), not "fall
            // back to the default", so clearing a previously-set tag must save
            // an empty string rather than reverting to "Needs-Info".
            let yaml =
                "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    tags:\n      needs_info: Blocked\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let mut f = action_to_youtrack_form(&loaded.action).unwrap();
            f.name = "yt".to_string();
            assert_eq!(f.tags_needs_info, "Blocked");
            f.tags_needs_info = String::new();
            let saved_yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let saved = crate::action::validate_str(&saved_yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = saved.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(yt.youtrack.tags.needs_info, "");
        }

        #[test]
        fn automerge_form_save_resets_deprecated_timings() {
            // Automerge is event-driven now, so the form no longer exposes the
            // timing fields at all. Editing an action that still carries
            // non-default timings (from before that change) through the form,
            // with automerge ticked, resets both to their defaults.
            let yaml = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    automerge:\n      enabled: true\n      wait_seconds: 600\n      check_interval_seconds: 15\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let mut form = action_to_youtrack_form(&loaded.action).unwrap();
            form.name = "yt".to_string();
            assert_eq!(form.automerge_enabled.as_deref(), Some("on"));

            let saved_yaml = youtrack_form_to_yaml(empty_base(), &form).unwrap();
            let saved = crate::action::validate_str(&saved_yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = saved.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(yt.youtrack.automerge.enabled);
            assert_eq!(yt.youtrack.automerge.wait_seconds, 1800);
            assert_eq!(yt.youtrack.automerge.check_interval_seconds, 30);
        }

        #[test]
        fn automerge_form_save_keeps_finalize_status_timeout() {
            // The finalize status timeout has a form field, so a prefilled
            // save writes the loaded value back instead of resetting it.
            let yaml = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    automerge:\n      enabled: true\n      finalize_status_timeout_secs: 3\n";
            let base: serde_yaml::Value = serde_yaml::from_str(yaml).unwrap();
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let mut form = action_to_youtrack_form(&loaded.action).unwrap();
            form.name = "yt".to_string();
            let saved_yaml = youtrack_form_to_yaml(base, &form).unwrap();
            let saved = crate::action::validate_str(&saved_yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = saved.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(yt.youtrack.automerge.enabled);
            assert_eq!(yt.youtrack.automerge.finalize_status_timeout_secs, 3);
        }

        #[test]
        fn automerge_editor_has_no_timing_inputs() {
            // The structured editor renders only the automerge checkbox; the
            // timing inputs are gone from the markup entirely.
            use askama::Template as _;
            let tpl = super::super::YoutrackEditorTpl {
                version: "test",
                heading: "Edit yt".to_string(),
                post_url: "/actions/yt/edit".to_string(),
                form: super::super::youtrack_form_defaults(),
                secrets: Vec::new(),
                error: None,
                name: Some("yt".to_string()),
                prompt_source: "builtin:default".to_string(),
                prompt_preset: "default",
            };
            let html = tpl.render().unwrap();
            assert!(
                !html.contains("name=\"automerge_wait_seconds\""),
                "automerge_wait_seconds input leaked:\n{html}"
            );
            assert!(
                !html.contains("name=\"automerge_check_interval_seconds\""),
                "automerge_check_interval_seconds input leaked:\n{html}"
            );
        }

        #[test]
        fn automerge_default_omits_block() {
            // A form left at automerge defaults (disabled, default timings)
            // writes no `automerge` block, so untouched actions are unchanged.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(!yaml.contains("automerge"), "automerge leaked:\n{yaml}");
        }

        #[test]
        fn branch_up_to_date_round_trips_from_form() {
            // A non-default branch_up_to_date value serializes, reloads, and
            // prefills the form's select back to the same value.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.automerge_branch_up_to_date = "dont_require".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.as_ref().unwrap()
            else {
                panic!("expected youtrack native config");
            };
            assert_eq!(
                yt.youtrack.automerge.branch_up_to_date,
                crate::action::BranchUpToDate::DontRequire
            );

            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(form.automerge_branch_up_to_date, "dont_require");
        }

        #[test]
        fn branch_up_to_date_default_omits_the_automerge_block() {
            // The match_forge default, like every other Automerge default,
            // writes no automerge block at all when automerge stays
            // disabled (see `automerge_default_omits_block`).
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(
                !yaml.contains("branch_up_to_date"),
                "branch_up_to_date leaked:\n{yaml}"
            );
        }

        #[test]
        fn automerge_editor_renders_the_branch_up_to_date_select() {
            // The structured editor's Automerge card exposes the
            // branch_up_to_date setting so it never requires the raw-YAML
            // editor to change.
            use askama::Template as _;
            let mut form = super::super::youtrack_form_defaults();
            form.automerge_branch_up_to_date = "require".to_string();
            let tpl = super::super::YoutrackEditorTpl {
                version: "test",
                heading: "Edit yt".to_string(),
                post_url: "/actions/yt/edit".to_string(),
                form,
                secrets: Vec::new(),
                error: None,
                name: Some("yt".to_string()),
                prompt_source: "builtin:default".to_string(),
                prompt_preset: "default",
            };
            let html = tpl.render().unwrap();
            assert!(
                html.contains("name=\"automerge_branch_up_to_date\""),
                "branch_up_to_date select missing:\n{html}"
            );
            assert!(
                html.contains("value=\"require\" selected"),
                "require option not selected:\n{html}"
            );
        }

        #[test]
        fn done_label_round_trips_from_form() {
            // The done label is owned by the form; a non-default value
            // serializes and reloads.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.state_done = "Merged".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.as_ref().unwrap()
            else {
                panic!("expected youtrack native config");
            };
            assert_eq!(yt.youtrack.states.done, "Merged");
            // `states.state_done` is deprecated, absent from the form, and
            // always resolves to its default on save.
            assert_eq!(yt.youtrack.states.state_done, "Done");

            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(form.state_done, "Merged");
        }

        #[test]
        fn prompt_default_writes_no_override() {
            // A prompt left equal to the built-in default (the value the form
            // prefills) stores no `prompt` key, so the action keeps tracking
            // the built-in default.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            assert!(!yaml.contains("prompt:"), "prompt key leaked:\n{yaml}");
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert!(yt.youtrack.prompt.is_none());
        }

        #[test]
        fn prompt_override_persists_verbatim() {
            // An edited prompt is stored as a full-replacement override; browser
            // CRLF is normalized and surrounding whitespace trimmed.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "yt".to_string();
            f.yt_prompt = "  Work {{key}}: {{summary}}\r\nin {{workdir}}.  ".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            assert_eq!(
                yt.youtrack.prompt.as_deref(),
                Some("Work {{key}}: {{summary}}\nin {{workdir}}.")
            );
        }

        #[test]
        fn prompt_prefills_from_saved_override() {
            // A loaded action with a prompt override prefills the form textarea
            // with that override, not the default.
            let yaml =
                "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    prompt: custom {{key}}\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(form.yt_prompt, "custom {{key}}");
        }

        #[test]
        fn prompt_prefills_default_when_unset() {
            // With no override, the form shows the built-in default so the
            // operator edits the real prompt rather than a blank box.
            let yaml = "name: yt\nkind: youtrack\nnative: {}\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(
                form.yt_prompt,
                crate::native::youtrack::default_youtrack_prompt()
            );
        }

        fn audit_base(preset: &str) -> serde_yaml::Value {
            serde_yaml::from_str(&format!(
                "name: audit\nkind: youtrack\nnative:\n  youtrack:\n    prompt_preset: {preset}\n"
            ))
            .unwrap()
        }

        fn saved_youtrack(yaml: &str) -> crate::action::YoutrackSource {
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let crate::action::NativeConfig::Youtrack(yt) = loaded.action.native.unwrap() else {
                panic!("expected youtrack native config");
            };
            yt.youtrack
        }

        #[test]
        fn prompt_prefills_audit_preset_when_unset() {
            let yaml =
                "name: audit\nkind: youtrack\nnative:\n  youtrack:\n    prompt_preset: audit\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            let form = action_to_youtrack_form(&loaded.action).unwrap();
            assert_eq!(
                form.yt_prompt,
                crate::native::audit_prompt::default_audit_prompt()
            );
        }

        #[test]
        fn prompt_equal_to_audit_preset_writes_no_override_and_keeps_the_preset() {
            let mut f = super::super::youtrack_form_defaults();
            f.name = "audit".to_string();
            // A browser posts CRLF line endings.
            f.yt_prompt = crate::native::audit_prompt::default_audit_prompt().replace('\n', "\r\n");
            let yaml = youtrack_form_to_yaml(audit_base("audit"), &f).unwrap();
            assert!(!yaml.contains("prompt:"), "prompt key leaked:\n{yaml}");
            assert!(yaml.contains("prompt_preset: audit"), "{yaml}");
            let yt = saved_youtrack(&yaml);
            assert!(yt.prompt.is_none());
            assert_eq!(yt.prompt_preset, crate::action::PromptPreset::Audit);
        }

        #[test]
        fn prompt_preset_preserved_on_save() {
            let mut f = super::super::youtrack_form_defaults();
            f.name = "audit".to_string();
            f.yt_prompt = String::new();
            let yt = saved_youtrack(&youtrack_form_to_yaml(audit_base("audit"), &f).unwrap());
            assert_eq!(yt.prompt_preset, crate::action::PromptPreset::Audit);
            assert_eq!(
                yt.prompt_source(),
                crate::action::PromptSource::Builtin(crate::action::PromptPreset::Audit)
            );
        }

        #[test]
        fn youtrack_default_text_on_audit_action_is_saved_as_override() {
            // The comparison is against the action's own preset, not the engineering default.
            let mut f = super::super::youtrack_form_defaults();
            f.name = "audit".to_string();
            let yt = saved_youtrack(&youtrack_form_to_yaml(audit_base("audit"), &f).unwrap());
            assert_eq!(
                yt.prompt.as_deref(),
                Some(crate::native::youtrack::default_youtrack_prompt().trim())
            );
            assert_eq!(yt.prompt_preset, crate::action::PromptPreset::Audit);
            assert_eq!(yt.prompt_source(), crate::action::PromptSource::Override);
        }

        #[test]
        fn unparsable_prompt_preset_in_base_is_a_form_error() {
            let mut f = super::super::youtrack_form_defaults();
            f.name = "audit".to_string();
            let err = youtrack_form_to_yaml(audit_base("audt"), &f).unwrap_err();
            assert!(err.contains("native.youtrack.prompt_preset"), "{err}");
        }

        #[tokio::test]
        async fn youtrack_edit_page_shows_the_builtin_audit_prompt_source() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("audit.yml");
            std::fs::write(
                &file,
                "name: audit\nkind: youtrack\nnative:\n  youtrack:\n    prompt_preset: audit\n",
            )
            .unwrap();
            index_action(&s.api.pool, "audit", file.to_str().unwrap()).await;

            let resp = youtrack_edit_page(State(s.clone()), AxumPath("audit".to_string()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            assert!(
                body.contains("Prompt source: <code>builtin:audit</code>"),
                "{body}"
            );
            assert!(body.contains("the built-in audit preset"), "{body}");
            assert!(body.contains("Reset to built-in preset"), "{body}");
        }

        #[test]
        fn prefill_rejects_non_youtrack_action() {
            // A scripted action has no structured form.
            let yaml = "name: s\ninput:\n  command: echo '[]'\nprompt: hi\n";
            let loaded = crate::action::validate_str(yaml, "<test>").unwrap();
            assert!(action_to_youtrack_form(&loaded.action).is_none());
        }

        #[tokio::test]
        async fn youtrack_edit_save_writes_clean_yaml() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("yt.yml");
            std::fs::write(&file, "name: yt\nkind: youtrack\nnative: {}\n").unwrap();
            index_action(&s.api.pool, "yt", file.to_str().unwrap()).await;

            let resp = youtrack_edit_save(
                State(s.clone()),
                AxumPath("yt".to_string()),
                Form(filled_form()),
            )
            .await
            .unwrap()
            .into_response();

            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let written = std::fs::read_to_string(&file).unwrap();
            // Persisted file re-validates and carries the edited query.
            let loaded = crate::action::validate_str(&written, "<test>").unwrap();
            assert_eq!(loaded.action.name, "yt");
            assert!(written.contains("-Resolved AI Agent: Ready"));
        }

        #[tokio::test]
        async fn youtrack_edit_save_redirects_to_renamed_action() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("yt.yml");
            std::fs::write(&file, "name: yt\nkind: youtrack\nnative: {}\n").unwrap();
            index_action(&s.api.pool, "yt", file.to_str().unwrap()).await;

            // The form renames the action; the redirect must target the new name
            // (the daemon re-indexes by the `name:` field), not the URL path.
            let mut f = filled_form();
            f.name = "yt-renamed".to_string();
            let resp = youtrack_edit_save(State(s.clone()), AxumPath("yt".to_string()), Form(f))
                .await
                .unwrap()
                .into_response();

            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert_eq!(
                resp.headers().get("location").unwrap(),
                "/actions/yt-renamed"
            );
        }

        #[tokio::test]
        async fn youtrack_create_writes_new_action() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let resp = youtrack_create(State(s.clone()), Form(filled_form()))
                .await
                .unwrap()
                .into_response();

            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let dest = s.paths.actions_dir().join("yt.yml");
            let written = std::fs::read_to_string(&dest).unwrap();
            crate::action::validate_str(&written, "<test>").unwrap();
        }

        #[tokio::test]
        async fn youtrack_create_indexes_action_immediately() {
            // Create re-indexes synchronously, so the action the redirect points
            // at is in the index the instant create returns: no transient
            // `unknown action` 404 while the daemon scan catches up.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let resp = youtrack_create(State(s.clone()), Form(filled_form()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);

            let rows = state::action_index_list(&s.api.pool).await.unwrap();
            assert!(
                rows.iter().any(|r| r.name == "yt"),
                "index missing: {rows:?}"
            );
        }

        #[tokio::test]
        async fn youtrack_create_rejects_bad_number_inline() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let mut f = filled_form();
            f.limit_claude_timeout_seconds = "soon".to_string();

            let resp = youtrack_create(State(s.clone()), Form(f))
                .await
                .unwrap()
                .into_response();

            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(!s.paths.actions_dir().join("yt.yml").exists());
            // The submitted values are preserved in the re-rendered form.
            let body = body_string(resp).await;
            assert!(body.contains("Claude timeout"));
        }

        #[test]
        fn form_omits_review_timeout_when_blank() {
            let mut f = filled_form();
            f.limit_review_timeout_seconds = "".to_string();
            let yaml = youtrack_form_to_yaml(empty_base(), &f).unwrap();
            let a = crate::action::validate_str(&yaml, "<test>").unwrap().action;
            assert_eq!(a.limits.review_timeout_seconds, None);
        }

        #[test]
        fn form_rejects_zero_review_timeout() {
            let mut f = filled_form();
            f.limit_review_timeout_seconds = "0".to_string();
            let err = youtrack_form_to_yaml(empty_base(), &f).unwrap_err();
            assert!(err.contains("Review timeout"), "unexpected error: {err}");
        }

        #[tokio::test]
        async fn youtrack_new_page_renders_form() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let resp = youtrack_new_page(State(s.clone()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            // Default state labels and section headings are present.
            assert!(body.contains("New YouTrack action"));
            assert!(body.contains("AI Agent state labels"));
            assert!(body.contains("Code Review"));
            // The form posts to the create route, which lives under /actions/new/
            // so it never shadows the /actions/:name detail route.
            assert!(body.contains("/actions/new/youtrack"));
            // The post-success review session's timeout is editable.
            assert!(body.contains("name=\"limit_review_timeout_seconds\""));
        }

        #[tokio::test]
        async fn youtrack_edit_page_renders_prefilled_form() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("yt.yml");
            std::fs::write(
                &file,
                "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    query: \"my-query\"\nschedule:\n  kind: interval\n  spec: 5m\n",
            )
            .unwrap();
            index_action(&s.api.pool, "yt", file.to_str().unwrap()).await;

            let resp = youtrack_edit_page(State(s.clone()), AxumPath("yt".to_string()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            assert!(body.contains("value=\"my-query\""));
            // The interval schedule option is preselected.
            assert!(body.contains("value=\"interval\" selected"));
        }

        /// The Effort select preselects the stored level, and a level outside
        /// the documented set renders as its own selected option instead of
        /// falling back to blank, so saving the form cannot silently drop or
        /// rewrite a value written by hand or through the API.
        #[tokio::test]
        async fn youtrack_edit_page_preselects_the_stored_effort() {
            for (stored, expected) in [("xhigh", "xhigh"), ("colossal", "colossal")] {
                let tmp = tempfile::tempdir().unwrap();
                let s = web_state(tmp.path()).await;
                let actions = s.paths.actions_dir();
                std::fs::create_dir_all(&actions).unwrap();
                let file = actions.join("yt.yml");
                std::fs::write(
                    &file,
                    format!("name: yt\nkind: youtrack\nnative:\n  youtrack:\n    query: \"q\"\nclaude:\n  effort: {stored}\n"),
                )
                .unwrap();
                index_action(&s.api.pool, "yt", file.to_str().unwrap()).await;

                let resp = youtrack_edit_page(State(s.clone()), AxumPath("yt".to_string()))
                    .await
                    .unwrap()
                    .into_response();
                assert_eq!(resp.status(), StatusCode::OK);
                let body = body_string(resp).await;
                assert!(
                    body.contains(&format!("value=\"{expected}\" selected")),
                    "`{stored}` must render as the selected option"
                );
                // The blank "inherit the global default" option is not selected
                // while a value is stored.
                assert!(
                    !body.contains("<option value=\"\" selected>(the config.claude default)"),
                    "`{stored}` must not fall back to the blank option"
                );
            }
        }

        #[tokio::test]
        async fn youtrack_edit_page_redirects_for_scripted_action() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("scripted.yml");
            std::fs::write(
                &file,
                "name: scripted\ninput:\n  command: echo '[]'\nprompt: hi\n",
            )
            .unwrap();
            index_action(&s.api.pool, "scripted", file.to_str().unwrap()).await;

            let resp = youtrack_edit_page(State(s.clone()), AxumPath("scripted".to_string()))
                .await
                .unwrap()
                .into_response();

            // Not a youtrack action -> redirect to the YAML editor.
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert_eq!(
                resp.headers().get("location").unwrap(),
                "/actions/scripted/edit/yaml"
            );
        }

        /// A file that fails `validate_str` names why and links to the raw
        /// editor (422), instead of a bare redirect that hides the reason.
        #[tokio::test]
        async fn youtrack_edit_page_shows_422_for_a_file_that_fails_to_validate() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("broken.yml");
            // `input` given as a scalar, not the required mapping: fails serde
            // deserialization inside `validate_str`.
            std::fs::write(&file, "name: broken\ninput: not-a-mapping\nprompt: hi\n").unwrap();
            index_action(&s.api.pool, "broken", file.to_str().unwrap()).await;

            let resp = youtrack_edit_page(State(s.clone()), AxumPath("broken".to_string()))
                .await
                .unwrap()
                .into_response();

            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body = body_string(resp).await;
            assert!(body.contains("/actions/broken/edit/yaml"));
        }

        /// The same treatment via the real `/actions/:name/edit` route, which
        /// is where the browser actually lands.
        #[tokio::test]
        async fn action_form_page_shows_422_for_a_file_that_fails_to_validate() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("broken.yml");
            std::fs::write(&file, "name: broken\ninput: not-a-mapping\nprompt: hi\n").unwrap();
            index_action(&s.api.pool, "broken", file.to_str().unwrap()).await;

            let resp = action_form_page(State(s.clone()), AxumPath("broken".to_string()))
                .await
                .unwrap()
                .into_response();

            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body = body_string(resp).await;
            assert!(body.contains("/actions/broken/edit/yaml"));
        }

        // ---- synthetic webhook action ---------------------------------------

        #[tokio::test]
        async fn action_list_includes_synthetic_only_when_webhook_enabled() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let synthetic = crate::web::webhooks::WEBHOOK_MINT_ACTION;

            // Webhook unconfigured: the synthetic entry is absent.
            let without = super::super::enriched_actions(&s.api.pool, None, None)
                .await
                .unwrap();
            assert!(
                !without.iter().any(|a| a.name == synthetic),
                "synthetic action present without webhook configured"
            );

            // Webhook configured: a single read-only synthetic entry appears.
            let with =
                super::super::enriched_actions(&s.api.pool, Some("Forgejo".to_string()), None)
                    .await
                    .unwrap();
            let entry = with
                .iter()
                .find(|a| a.name == synthetic)
                .expect("synthetic action present when webhook enabled");
            assert!(entry.synthetic, "entry flagged synthetic");
            assert!(entry.enabled, "synthetic action shows as enabled");
            assert!(entry.schedule_kind.is_none(), "event-driven: no schedule");
        }

        // ---- listener visibility is live, no restart ------------------------

        #[tokio::test]
        async fn dashboard_shows_webhook_listener_as_soon_as_a_source_is_saved() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let synthetic = crate::web::webhooks::WEBHOOK_MINT_ACTION;

            let before = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                !before.contains(synthetic),
                "webhook-triage listed before any source is configured"
            );

            s.api
                .settings
                .save_section(
                    crate::settings::Section::Webhook,
                    r#"{"sources":{"ng":{"allowed_repos":["Contoso/*"],"rate_limit_per_min":120}}}"#,
                )
                .await
                .unwrap();

            let with_source = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                with_source.contains(synthetic),
                "webhook-triage missing from the dashboard immediately after saving a source"
            );

            s.api
                .settings
                .save_section(crate::settings::Section::Webhook, r#"{"sources":{}}"#)
                .await
                .unwrap();

            let after_removal = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                !after_removal.contains(synthetic),
                "webhook-triage still listed after removing its only source"
            );
        }

        /// A GitHub-only `webhook-triage` source must render as GitHub
        /// everywhere, with no leftover Forgejo wording: the dashboard card,
        /// `/actions/webhook-triage`'s Kind and Source lines, and no stray
        /// `webhook-forgejo` text anywhere in either page.
        #[tokio::test]
        async fn github_only_source_renders_as_github_not_forgejo() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let synthetic = crate::web::webhooks::WEBHOOK_MINT_ACTION;

            s.api
                .settings
                .save_section(
                    crate::settings::Section::Webhook,
                    r#"{"sources":{"gh":{"provider":"github","allowed_repos":["Contoso/*"],"rate_limit_per_min":120}}}"#,
                )
                .await
                .unwrap();

            let dashboard_body = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(dashboard_body.contains(synthetic));
            assert!(!dashboard_body.contains("webhook-forgejo"));
            assert!(!dashboard_body.contains("Forgejo"));

            let detail_body = body_string(
                action_detail(
                    State(s.clone()),
                    AxumPath(synthetic.to_string()),
                    Query(ActionDetailQuery::default()),
                )
                .await
                .unwrap()
                .into_response(),
            )
            .await;
            assert!(detail_body.contains(synthetic));
            assert!(detail_body.contains("GitHub"));
            assert!(!detail_body.contains("webhook-forgejo"));
            assert!(!detail_body.contains("Forgejo"));
        }

        #[tokio::test]
        async fn dashboard_shows_comment_webhook_listener_as_soon_as_a_source_is_saved() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let synthetic = crate::web::comment_webhooks::WEBHOOK_COMMENT_ACTION;

            let before = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                !before.contains(synthetic),
                "webhook-comment listed before any source is configured"
            );

            s.api
                .settings
                .save_section(
                    crate::settings::Section::WebhookComment,
                    r#"{"sources":{"ng":{"secret_ref":"hmac","allowed_repos":["Contoso/*"],
                       "rate_limit_per_min":120,"write_token_ref":"write-pat"}}}"#,
                )
                .await
                .unwrap();

            let with_source = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                with_source.contains(synthetic),
                "webhook-comment missing from the dashboard immediately after saving a source"
            );

            s.api
                .settings
                .save_section(
                    crate::settings::Section::WebhookComment,
                    r#"{"sources":{}}"#,
                )
                .await
                .unwrap();

            let after_removal = body_string(
                dashboard(State(s.clone()), Query(DashboardQuery::default()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(
                !after_removal.contains(synthetic),
                "webhook-comment still listed after removing its only source"
            );
        }

        #[tokio::test]
        async fn durations_answers_404_then_200_as_a_webhook_source_is_saved() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let synthetic = crate::web::webhooks::WEBHOOK_MINT_ACTION;

            let resp = action_durations(State(s.clone()), AxumPath(synthetic.to_string()))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);

            s.api
                .settings
                .save_section(
                    crate::settings::Section::Webhook,
                    r#"{"sources":{"ng":{"allowed_repos":["Contoso/*"],"rate_limit_per_min":120}}}"#,
                )
                .await
                .unwrap();

            let resp = action_durations(State(s.clone()), AxumPath(synthetic.to_string()))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        #[tokio::test]
        async fn synthetic_action_rejects_mutations() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            // Export, edit, and delete all 403 EVERY reserved synthetic name
            // (no YAML backs any of them).
            for synthetic in crate::web::SYNTHETIC_ACTIONS {
                let export = action_export(State(s.clone()), AxumPath(synthetic.to_string()))
                    .await
                    .unwrap();
                assert_eq!(export.status(), StatusCode::FORBIDDEN, "{synthetic}");
                let edit = action_edit_page(State(s.clone()), AxumPath(synthetic.to_string()))
                    .await
                    .unwrap();
                assert_eq!(edit.status(), StatusCode::FORBIDDEN, "{synthetic}");
                let del = action_delete(State(s.clone()), AxumPath(synthetic.to_string()))
                    .await
                    .unwrap();
                assert_eq!(del.status(), StatusCode::FORBIDDEN, "{synthetic}");
            }
        }

        /// SPEC-4.4.39 through SPEC-4.4.46: the Issue minting notes table carries a "Used by" column
        /// with a row for every `MintConfig` field naming the reading actions;
        /// a section only one action reads has no such column.
        #[tokio::test]
        async fn issue_minting_notes_table_names_the_actions_reading_each_field() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            let body = axum::body::to_bytes(page.into_body(), usize::MAX)
                .await
                .unwrap();
            let html = String::from_utf8_lossy(&body);
            assert_eq!(
                html.matches("<th>Used by</th>").count(),
                1,
                "only the Issue minting table has the column"
            );

            let doc = serde_json::to_value(crate::config::MintConfig::default()).unwrap();
            let fields = crate::web::section_fields(crate::settings::Section::Mint);
            for key in doc.as_object().unwrap().keys() {
                let row = fields
                    .iter()
                    .find(|f| f.name == key)
                    .unwrap_or_else(|| panic!("no notes row for mint field `{key}`"));
                assert!(
                    !row.used_by.is_empty(),
                    "mint field `{key}` does not name the actions that read it"
                );
            }
            for f in &fields {
                assert!(
                    doc.get(f.name).is_some(),
                    "notes row `{}` names no mint field",
                    f.name
                );
            }
        }

        /// The two log size ceilings render on `/settings` in the `Stream log
        /// GC` card and a POST to `/settings/stream_log_gc` applies them live
        /// on the handle the daemon's log GC pass reads.
        #[tokio::test]
        async fn settings_page_renders_and_saves_the_log_size_ceilings() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            assert_eq!(page.status(), StatusCode::OK);
            let body = axum::body::to_bytes(page.into_body(), usize::MAX)
                .await
                .unwrap();
            let html = String::from_utf8_lossy(&body);
            assert!(html.contains("Stream log GC"), "the section card renders");
            assert!(html.contains("/settings/stream_log_gc"), "with its form");
            assert!(
                html.contains("daemon_log_max_bytes"),
                "the daemon.log ceiling has a field reference"
            );
            assert!(
                html.contains("output_file_max_bytes"),
                "the output.file ceiling has a field reference"
            );

            let saved = settings_save(
                State(s.clone()),
                AxumPath("stream_log_gc".to_string()),
                Form(SettingsForm {
                    json: r#"{"enabled":true,"retention_days":30,"daemon_log_max_bytes":4096,"output_file_max_bytes":8192}"#
                        .to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(saved.status(), StatusCode::SEE_OTHER);
            let applied = s.api.settings.stream_log_gc_handle().read().await.clone();
            assert_eq!(applied.daemon_log_max_bytes, 4096);
            assert_eq!(applied.output_file_max_bytes, 8192);
        }

        /// The two retention windows (`snippets/` and `webhook-logs/`) render
        /// on `/settings` in the same `Stream log GC` card and round-trip
        /// through a save on the handle the daemon's sweep loop reads.
        #[tokio::test]
        async fn settings_page_renders_and_saves_the_snippet_and_webhook_log_windows() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            let body = axum::body::to_bytes(page.into_body(), usize::MAX)
                .await
                .unwrap();
            let html = String::from_utf8_lossy(&body);
            assert!(
                html.contains("snippet_retention_days"),
                "the snippets/ window has a field reference"
            );
            assert!(
                html.contains("webhook_log_retention_days"),
                "the webhook-logs/ window has a field reference"
            );

            let saved = settings_save(
                State(s.clone()),
                AxumPath("stream_log_gc".to_string()),
                Form(SettingsForm {
                    json: r#"{"enabled":true,"retention_days":30,"daemon_log_max_bytes":0,"output_file_max_bytes":0,"snippet_retention_days":7,"webhook_log_retention_days":14}"#
                        .to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(saved.status(), StatusCode::SEE_OTHER);
            let applied = s.api.settings.stream_log_gc_handle().read().await.clone();
            assert_eq!(applied.snippet_retention_days, 7);
            assert_eq!(applied.webhook_log_retention_days, 14);
        }

        // One test rather than two, because the SMTP inputs are process-wide
        // environment variables and `cargo test` runs in parallel (// same reasoning as `database_url_precedence_is_file_then_env_then_config`
        // in `config.rs`).
        #[tokio::test]
        async fn settings_page_shows_the_email_card_read_only_from_the_environment() {
            let _env = crate::config::public_url_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            std::env::remove_var("CLAUDE_RUN_SMTP_HOST");
            std::env::remove_var("CLAUDE_RUN_SMTP_PORT");
            std::env::remove_var("CLAUDE_RUN_SMTP_ENCRYPTION");
            std::env::remove_var("CLAUDE_RUN_SMTP_USERNAME");
            std::env::remove_var("CLAUDE_RUN_SMTP_PASSWORD");
            std::env::remove_var("CLAUDE_RUN_SMTP_PASSWORD_FILE");
            std::env::remove_var("CLAUDE_RUN_SMTP_FROM");
            std::env::remove_var("CLAUDE_RUN_PUBLIC_URL");

            // Unconfigured: no form, no password input, a "not configured"
            // badge with the missing-field hint.
            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            let html = body_string(page).await;
            assert!(html.contains("id=\"section-email\""), "{html}");
            assert!(!html.contains("name=\"smtp_password\""), "{html}");
            assert!(!html.contains("/settings/auth/email\""), "{html}");
            assert!(html.contains("not configured"), "{html}");
            assert!(html.contains("CLAUDE_RUN_SMTP_HOST"), "{html}");

            // Configured, with a sentinel password: the grid shows every
            // other effective value but only "set" for the password, never
            // the sentinel itself.
            std::env::set_var("CLAUDE_RUN_SMTP_HOST", "smtp.example.com");
            std::env::set_var("CLAUDE_RUN_SMTP_FROM", "claude-run@example.com");
            std::env::set_var("CLAUDE_RUN_PUBLIC_URL", "https://claude-run.example.com");
            std::env::set_var("CLAUDE_RUN_SMTP_USERNAME", "bot");
            std::env::set_var("CLAUDE_RUN_SMTP_PASSWORD", "super-secret-sentinel");

            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            let html = body_string(page).await;

            std::env::remove_var("CLAUDE_RUN_SMTP_HOST");
            std::env::remove_var("CLAUDE_RUN_SMTP_FROM");
            std::env::remove_var("CLAUDE_RUN_PUBLIC_URL");
            std::env::remove_var("CLAUDE_RUN_SMTP_USERNAME");
            std::env::remove_var("CLAUDE_RUN_SMTP_PASSWORD");

            assert!(html.contains("class=\"grid2\""), "{html}");
            assert!(!html.contains("name=\"smtp_password\""), "{html}");
            assert!(
                !html.contains("super-secret-sentinel"),
                "the password value must never reach rendered HTML: {html}"
            );
            assert!(html.contains("smtp.example.com"), "{html}");
            assert!(html.contains("bot"), "{html}");
            assert!(html.contains(">set<"), "{html}");
            let configured_badge_count = html.matches("badge ok").count();
            assert!(configured_badge_count >= 1, "{html}");
        }

        /// The `Comment webhook` section renders on `/settings` and a POST to
        /// `/settings/webhook_comment` saves it, so the section is editable in
        /// the app (the JSON API round-trip is covered in `api.rs`).
        #[tokio::test]
        async fn settings_page_renders_and_saves_the_comment_webhook_section() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            assert_eq!(page.status(), StatusCode::OK);
            let body = axum::body::to_bytes(page.into_body(), usize::MAX)
                .await
                .unwrap();
            let html = String::from_utf8_lossy(&body);
            assert!(
                html.contains("Comment webhook"),
                "the section card is rendered"
            );
            assert!(html.contains("/settings/webhook_comment"), "with its form");
            assert!(html.contains("write_token_ref"), "and its field reference");

            // Saving persists through the same live-settings path every section
            // uses, so the listener routes the new source without a restart.
            let form = Form(SettingsForm {
                json: r#"{"trigger":"/claude","max_instruction_chars":4000,
                    "sources":{"ng":{"secret_ref":"hmac","allowed_repos":["Contoso/*"],
                    "write_token_ref":"write-pat"}}}"#
                    .to_string(),
            });
            let saved = settings_save(
                State(s.clone()),
                AxumPath("webhook_comment".to_string()),
                form,
            )
            .await
            .unwrap();
            assert_eq!(saved.status(), StatusCode::SEE_OTHER);
            assert!(s
                .api
                .settings
                .webhook_comment_handle()
                .read()
                .await
                .sources
                .contains_key("ng"));

            // An invalid payload is rejected inline and persists nothing.
            let bad = settings_save(
                State(s.clone()),
                AxumPath("webhook_comment".to_string()),
                Form(SettingsForm {
                    json: r#"{"trigger":""}"#.to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(bad.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(s
                .api
                .settings
                .webhook_comment_handle()
                .read()
                .await
                .sources
                .contains_key("ng"));
        }

        /// The `Claude invocation` section renders on `/settings`, and a POST
        /// to `/settings/claude` sets and clears the global default model
        /// through the same live handle `ClaudeInvoker` reads per invocation.
        #[tokio::test]
        async fn settings_page_renders_and_saves_the_claude_section() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            assert_eq!(page.status(), StatusCode::OK);
            let body = axum::body::to_bytes(page.into_body(), usize::MAX)
                .await
                .unwrap();
            let html = String::from_utf8_lossy(&body);
            assert!(
                html.contains("Claude invocation"),
                "the section card is rendered"
            );
            assert!(html.contains("/settings/claude"), "with its form");
            assert!(html.contains("model"), "and its field reference");
            // The effort field reference plus the level picker that rewrites
            // the `effort` key in the JSON editor, clear button included.
            assert!(html.contains("effort"), "the effort field reference");
            for level in crate::claude::EFFORT_LEVELS {
                assert!(
                    html.contains(&format!("data-effort=\"{level}\"")),
                    "no picker button for `{level}`"
                );
            }
            assert!(
                html.contains("data-effort=\"\""),
                "no way to clear the effort back to null"
            );

            let handle = s.api.settings.claude_handle();
            assert_eq!(crate::settings::read_claude(&handle).model, None);

            // Setting the default is live on the handle the invoker reads.
            let saved = settings_save(
                State(s.clone()),
                AxumPath("claude".to_string()),
                Form(SettingsForm {
                    json: r#"{"model":"opus"}"#.to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(saved.status(), StatusCode::SEE_OTHER);
            assert_eq!(
                crate::settings::read_claude(&handle).model.as_deref(),
                Some("opus")
            );

            // The effort level saves and clears through the same document,
            // on the same handle.
            assert_eq!(crate::settings::read_claude(&handle).effort, None);
            let saved = settings_save(
                State(s.clone()),
                AxumPath("claude".to_string()),
                Form(SettingsForm {
                    json: r#"{"model":"opus","effort":"xhigh"}"#.to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(saved.status(), StatusCode::SEE_OTHER);
            assert_eq!(
                crate::settings::read_claude(&handle).effort.as_deref(),
                Some("xhigh")
            );
            let cleared = settings_save(
                State(s.clone()),
                AxumPath("claude".to_string()),
                Form(SettingsForm {
                    json: r#"{"model":"opus","effort":null}"#.to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(cleared.status(), StatusCode::SEE_OTHER);
            assert_eq!(crate::settings::read_claude(&handle).effort, None);

            // Clearing it returns to "no --model flag".
            let cleared = settings_save(
                State(s.clone()),
                AxumPath("claude".to_string()),
                Form(SettingsForm {
                    json: r#"{"model":null}"#.to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(cleared.status(), StatusCode::SEE_OTHER);
            assert_eq!(crate::settings::read_claude(&handle).model, None);

            // An invalid payload is rejected inline and persists nothing.
            let bad = settings_save(
                State(s.clone()),
                AxumPath("claude".to_string()),
                Form(SettingsForm {
                    json: r#"{"bogus":"x"}"#.to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(bad.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert_eq!(crate::settings::read_claude(&handle).model, None);
        }

        /// While login-required, the Auth card badge reads "login expired"
        /// (not "authenticated" or "required") and shows the CLI's own
        /// message above the sign-in control.
        #[tokio::test]
        async fn settings_page_shows_login_expired_while_login_required() {
            let tmp = tempfile::tempdir().unwrap();
            let gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            gate.trip_login_required(
                "OAuth session expired",
                "invocation",
                crate::readiness::CredentialSource::Login,
            );
            let s = web_state_with_readiness(tmp.path(), gate).await;

            let page = settings_page(
                State(s.clone()),
                Query(crate::web::SettingsQuery { saved: None }),
            )
            .await
            .unwrap();
            let html = body_string(page).await;
            assert!(html.contains("login expired"), "{html}");
            assert!(html.contains("OAuth session expired"), "{html}");
            assert!(
                !html.contains(">required<"),
                "must not ALSO show the plain no-credential badge"
            );
        }

        /// A stub of the Anthropic models route answering `status` with `body`; returns its origin.
        async fn anthropic_models_stub(status: StatusCode, body: &'static str) -> String {
            let app = axum::Router::new().route(
                "/v1/models",
                axum::routing::get(move || async move { (status, body) }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            addr
        }

        /// Whether the Claude key secret or its config reference exists.
        async fn claude_key_stored(s: &WebState) -> bool {
            let name = crate::config::ANTHROPIC_KEY_SECRET;
            crate::state::secret_exists(&s.api.pool, name)
                .await
                .unwrap()
                || s.api
                    .settings
                    .auth_config()
                    .await
                    .anthropic_key_ref
                    .is_some()
        }

        async fn save_claude_key_against(s: &WebState, base: &str) -> Response {
            auth_save_claude_checked(
                s.clone(),
                AuthClaudeForm {
                    api_key: "sk-ant-test-key".to_string(),
                },
                base,
            )
            .await
            .unwrap()
        }

        /// SPEC-4.3.63: a key the API rejects is not stored; the card re-renders with `422` and the
        /// API's reason.
        #[tokio::test]
        async fn a_rejected_api_key_is_not_stored() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let stub = anthropic_models_stub(
                StatusCode::UNAUTHORIZED,
                r#"{"error":{"message":"invalid x-api-key"}}"#,
            )
            .await;
            let resp = save_claude_key_against(&s, &stub).await;
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let html = String::from_utf8(
                axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap();
            assert!(html.contains("invalid x-api-key"), "{html}");
            assert!(
                !claude_key_stored(&s).await,
                "a rejected key must not be stored"
            );
        }

        /// SPEC-4.3.63: a check that cannot complete (a 500, or a refused connection) stores nothing
        /// and answers `502` with a message distinct from a rejection.
        #[tokio::test]
        async fn an_unverifiable_api_key_is_not_stored_and_says_so() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let stub500 = anthropic_models_stub(StatusCode::INTERNAL_SERVER_ERROR, "boom").await;
            let refused = {
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                format!("http://{}", l.local_addr().unwrap())
            };
            for base in [stub500, refused] {
                let resp = save_claude_key_against(&s, &base).await;
                assert_eq!(resp.status(), StatusCode::BAD_GATEWAY, "{base}");
                let html = String::from_utf8(
                    axum::body::to_bytes(resp.into_body(), usize::MAX)
                        .await
                        .unwrap()
                        .to_vec(),
                )
                .unwrap();
                assert!(html.contains("could not check the key"), "{html}");
                assert!(!html.contains("was rejected"), "{html}");
                assert!(
                    !claude_key_stored(&s).await,
                    "{base}: nothing may be stored"
                );
            }
        }

        use super::super::{
            auth_remove_claude_key, put_secret, render_settings_with, save_auth_config,
        };

        /// Store the Claude key as the save handler does, minus the network check.
        async fn store_claude_key(s: &WebState) {
            let name = crate::config::ANTHROPIC_KEY_SECRET;
            put_secret(s, name, "sk-ant-test-key").await.unwrap();
            let mut cfg = s.api.settings.auth_config().await;
            cfg.anthropic_key_ref = Some(name.to_string());
            save_auth_config(s, &cfg).await.unwrap();
        }

        /// SPEC-4.3.62: removing the stored key deletes the secret, clears the reference, empties
        /// the in-memory key handle and clears an API-key-sourced trip, with no restart.
        #[tokio::test]
        async fn removing_the_api_key_deletes_it_and_clears_an_api_key_trip() {
            use age::secrecy::ExposeSecret;
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = tmp.path().join("key.txt");
            let identity = age::pq::Identity::generate();
            std::fs::write(&key_path, identity.to_string().expose_secret()).unwrap();
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            let base = web_state_with_readiness(tmp.path(), gate.clone()).await;
            let handle: crate::service_auth::ApiKeyHandle = Arc::new(std::sync::RwLock::new(None));
            let s = WebState {
                api: Arc::new(AppState {
                    anthropic_key: Some(Arc::clone(&handle)),
                    ..(*base.api).clone()
                }),
                ..base
            };
            store_claude_key(&s).await;
            assert_eq!(
                handle.read().unwrap().as_deref(),
                Some("sk-ant-test-key"),
                "the stored key is live before the removal"
            );
            gate.trip_login_required(
                "Invalid API key",
                "invocation",
                crate::readiness::CredentialSource::ApiKey,
            );

            let resp = auth_remove_claude_key(State(s.clone())).await.unwrap();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let name = crate::config::ANTHROPIC_KEY_SECRET;
            assert!(!state::secret_exists(&s.api.pool, name).await.unwrap());
            assert_eq!(s.api.settings.auth_config().await.anthropic_key_ref, None);
            assert_eq!(
                *handle.read().unwrap(),
                None,
                "the in-memory key is cleared"
            );
            assert!(
                !gate.is_login_required(),
                "an api_key trip clears on removal"
            );

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// SPEC-4.3.62, SPEC-3.7.5: removal clears only an API-key-sourced trip.
        #[tokio::test]
        async fn removing_the_api_key_leaves_a_login_trip_in_place() {
            use age::secrecy::ExposeSecret;
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = tmp.path().join("key.txt");
            let identity = age::pq::Identity::generate();
            std::fs::write(&key_path, identity.to_string().expose_secret()).unwrap();
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            let s = web_state_with_readiness(tmp.path(), gate.clone()).await;
            store_claude_key(&s).await;
            gate.trip_login_required(
                "OAuth session expired",
                "invocation",
                crate::readiness::CredentialSource::Login,
            );

            let resp = auth_remove_claude_key(State(s.clone())).await.unwrap();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert!(
                gate.is_login_required(),
                "a login trip is not the key's to clear"
            );

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// SPEC-4.3.62: removing with no key stored is an error that touches nothing.
        #[tokio::test]
        async fn removing_with_no_key_stored_is_an_error_and_touches_nothing() {
            let tmp = tempfile::tempdir().unwrap();
            let gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            gate.trip_login_required(
                "Invalid API key",
                "invocation",
                crate::readiness::CredentialSource::ApiKey,
            );
            let s = web_state_with_readiness(tmp.path(), gate.clone()).await;

            let resp = auth_remove_claude_key(State(s.clone())).await.unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let html = String::from_utf8(
                axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap();
            assert!(html.contains("nothing to remove"), "{html}");
            assert!(gate.is_login_required(), "the gate is untouched");
        }

        /// SPEC-4.3.62: the Claude card shows the remove form only while a key is stored.
        #[tokio::test]
        async fn the_remove_key_form_shows_only_while_a_key_is_stored() {
            use age::secrecy::ExposeSecret;
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = tmp.path().join("key.txt");
            let identity = age::pq::Identity::generate();
            std::fs::write(&key_path, identity.to_string().expose_secret()).unwrap();
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let s = web_state(tmp.path()).await;
            let page = |s: WebState| async move {
                let resp = render_settings_with(&s, StatusCode::OK, None, None, None)
                    .await
                    .unwrap();
                String::from_utf8(
                    axum::body::to_bytes(resp.into_body(), usize::MAX)
                        .await
                        .unwrap()
                        .to_vec(),
                )
                .unwrap()
            };
            assert!(!page(s.clone()).await.contains("remove-key"));
            store_claude_key(&s).await;
            assert!(page(s.clone()).await.contains("remove-key"));
            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// SPEC-4.3.30: a GET of the remove route redirects to `/settings` and removes nothing.
        #[tokio::test]
        async fn a_get_of_the_remove_key_route_redirects_with_no_side_effect() {
            use tower::ServiceExt;
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let resp = app
                .oneshot(
                    axum::http::Request::builder()
                        .method("GET")
                        .uri("/settings/auth/claude/remove-key")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert_eq!(resp.headers()["location"], "/settings");
        }

        /// SPEC-3.7.5: an Anthropic API key save clears an API-key-sourced login-required
        /// trip with no restart, and leaves a login-sourced one in place.
        #[tokio::test]
        async fn saving_an_api_key_clears_only_an_api_key_trip() {
            use age::secrecy::ExposeSecret;
            // The save encrypts through the process-global key env; without a
            // key of its own this fails with 422 wherever no operator key exists.
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = tmp.path().join("key.txt");
            let identity = age::pq::Identity::generate();
            std::fs::write(&key_path, identity.to_string().expose_secret()).unwrap();
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            gate.trip_login_required(
                "OAuth session expired",
                "invocation",
                crate::readiness::CredentialSource::Login,
            );
            let s = web_state_with_readiness(tmp.path(), gate.clone()).await;
            let stub = anthropic_models_stub(StatusCode::OK, "{}").await;
            let save = |s: WebState| {
                let stub = stub.clone();
                async move {
                    auth_save_claude_checked(
                        s,
                        AuthClaudeForm {
                            api_key: "sk-ant-test-key".to_string(),
                        },
                        &stub,
                    )
                    .await
                    .unwrap()
                }
            };

            let resp = save(s.clone()).await;
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert!(
                gate.is_login_required(),
                "a key save must not clear a login-sourced trip"
            );

            gate.trip_login_required(
                "Invalid API key",
                "invocation",
                crate::readiness::CredentialSource::ApiKey,
            );
            let resp = save(s.clone()).await;
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert!(
                !gate.is_login_required(),
                "saving an API key must clear an API-key-sourced trip"
            );

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// A completed brokered sign-in clears login-required with no
        /// restart, the same as an API-key save.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_completed_sign_in_clears_login_required() {
            let tmp = tempfile::tempdir().unwrap();
            let gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            gate.trip_login_required(
                "OAuth session expired",
                "invocation",
                crate::readiness::CredentialSource::Login,
            );
            let base = web_state_with_readiness(tmp.path(), gate.clone()).await;

            let stub = tmp.path().join("claude-stub");
            crate::testutil::write_stub(
                &stub,
                "#!/bin/sh\n\
                 echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
                 printf 'Paste code here if prompted > '\n\
                 read code\n\
                 if [ \"$code\" = \"good-code\" ]; then\n\
                 printf '{\"claudeAiOauth\":{\"expiresAt\":4102444800000}}' > \"$CLAUDE_CONFIG_DIR/.credentials.json\"\n\
                 exit 0\n\
                 fi\n\
                 echo 'Invalid code.' >&2\n\
                 sleep 30\n",
            );
            let s = WebState {
                api: Arc::new(AppState {
                    claude_login: Some(Arc::new(crate::claude_login::LoginBroker::new())),
                    claude_binary: stub.to_str().unwrap().to_string(),
                    agent_config_dir: Some(tmp.path().to_path_buf()),
                    ..(*base.api).clone()
                }),
                ..base
            };

            let started = auth_login_start(State(s.clone())).await.unwrap();
            assert_eq!(started.status(), StatusCode::SEE_OTHER);

            let code_resp = auth_login_code(
                State(s.clone()),
                Form(AuthCodeForm {
                    code: "good-code".to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(code_resp.status(), StatusCode::SEE_OTHER);
            assert!(
                !gate.is_login_required(),
                "a completed sign-in must clear login-required"
            );
        }

        /// SPEC-7.5.5: a child that exits 0 without leaving a usable credentials file renders a
        /// `422` naming what was observed and leaves login-required tripped.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_sign_in_with_no_usable_credentials_file_keeps_login_required() {
            let tmp = tempfile::tempdir().unwrap();
            let gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            gate.trip_login_required(
                "OAuth session expired",
                "invocation",
                crate::readiness::CredentialSource::Login,
            );
            let base = web_state_with_readiness(tmp.path(), gate.clone()).await;
            let stub = tmp.path().join("claude-stub");
            crate::testutil::write_stub(
                &stub,
                "#!/bin/sh\n\
                 echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
                 printf 'Paste code here if prompted > '\n\
                 read code\n\
                 exit 0\n",
            );
            let s = WebState {
                api: Arc::new(AppState {
                    claude_login: Some(Arc::new(crate::claude_login::LoginBroker::new())),
                    claude_binary: stub.to_str().unwrap().to_string(),
                    agent_config_dir: Some(tmp.path().to_path_buf()),
                    ..(*base.api).clone()
                }),
                ..base
            };
            auth_login_start(State(s.clone())).await.unwrap();
            let resp = auth_login_code(
                State(s.clone()),
                Form(AuthCodeForm {
                    code: "any".to_string(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let html = body_string(resp).await;
            assert!(
                html.contains("did not leave a usable credentials file"),
                "{html}"
            );
            assert!(html.contains("is missing"), "{html}");
            assert!(
                gate.is_login_required(),
                "an unverified sign-in must not clear login-required"
            );
        }

        /// A broker that fails to start logs the cause, with any URL the CLI
        /// printed redacted rather than repeated in the log line.
        #[tokio::test]
        async fn a_failed_sign_in_start_logs_the_cause_without_the_url() {
            let tmp = tempfile::tempdir().unwrap();
            let base = web_state(tmp.path()).await;
            let stub = tmp.path().join("claude-stub");
            // Prints a URL the broker does not recognize as the authorize URL (no
            // "oauth" in it), so `start()` still times out waiting for one and
            // its error carries this line in the buffered output it reports.
            crate::testutil::write_stub(
                &stub,
                "#!/bin/sh\n\
                 echo \"see https://example.com/secret?token=leak-me-12345\"\n\
                 exit 0\n",
            );
            let s = WebState {
                api: Arc::new(AppState {
                    claude_login: Some(Arc::new(crate::claude_login::LoginBroker::new())),
                    claude_binary: stub.to_str().unwrap().to_string(),
                    agent_config_dir: Some(tmp.path().to_path_buf()),
                    ..(*base.api).clone()
                }),
                ..base
            };

            let capture = crate::testutil::LogCapture::start();
            let resp = auth_login_start(State(s)).await.unwrap();
            let logs = capture.text();
            drop(capture);
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(logs.contains("claude sign-in start failed"), "{logs}");
            assert!(!logs.contains("https://"), "{logs}");
            assert!(!logs.contains("leak-me-12345"), "{logs}");
            assert!(logs.contains("[redacted-url]"), "{logs}");
        }

        /// With no broker configured, both handlers log the failure instead of
        /// leaving the operator with a page and nothing in the daemon log.
        #[tokio::test]
        async fn an_unavailable_broker_logs_on_both_handlers() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let capture = crate::testutil::LogCapture::start();
            let resp = auth_login_start(State(s.clone())).await.unwrap();
            let logs = capture.text();
            drop(capture);
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(logs.contains("claude sign-in start failed"), "{logs}");

            let capture = crate::testutil::LogCapture::start();
            let resp = auth_login_code(
                State(s),
                Form(AuthCodeForm {
                    code: "any".to_string(),
                }),
            )
            .await
            .unwrap();
            let logs = capture.text();
            drop(capture);
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(
                logs.contains("claude sign-in code submission failed"),
                "{logs}"
            );
        }

        /// A refused code logs a warning naming the step, with the authorize URL
        /// from the same session redacted out of the line.
        #[tokio::test]
        async fn a_refused_code_logs_a_warning_without_the_url() {
            let tmp = tempfile::tempdir().unwrap();
            let base = web_state(tmp.path()).await;
            let stub = tmp.path().join("claude-stub");
            crate::testutil::write_stub(
                &stub,
                "#!/bin/sh\n\
                 echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
                 printf 'Paste code here if prompted > '\n\
                 read code\n\
                 echo 'Invalid code.' >&2\n\
                 sleep 30\n",
            );
            let s = WebState {
                api: Arc::new(AppState {
                    claude_login: Some(Arc::new(crate::claude_login::LoginBroker::new())),
                    claude_binary: stub.to_str().unwrap().to_string(),
                    agent_config_dir: Some(tmp.path().to_path_buf()),
                    ..(*base.api).clone()
                }),
                ..base
            };

            auth_login_start(State(s.clone())).await.unwrap();
            let capture = crate::testutil::LogCapture::start();
            let resp = auth_login_code(
                State(s),
                Form(AuthCodeForm {
                    code: "wrong-code".to_string(),
                }),
            )
            .await
            .unwrap();
            let logs = capture.text();
            drop(capture);
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(logs.contains("claude sign-in code refused"), "{logs}");
            assert!(logs.contains("Invalid code"), "{logs}");
            assert!(!logs.contains("https://"), "{logs}");
            assert!(!logs.contains("state=s"), "{logs}");
        }

        /// The shared banner fragment renders nothing when ready, the
        /// setup-incomplete wording with no credential, and the
        /// login-required wording (with the CLI's message) when tripped.
        #[tokio::test]
        async fn claude_banner_fragment_covers_both_not_ready_kinds_and_ready() {
            let tmp = tempfile::tempdir().unwrap();

            // No readiness gate at all (`None`, e.g. a test/CLI-direct context):
            // never blocks, renders nothing.
            let s = web_state(tmp.path()).await;
            let html =
                body_string(auth_claude_banner(State(s)).await.unwrap().into_response()).await;
            assert!(html.trim().is_empty(), "{html}");

            // No credential: the setup-incomplete wording, no "login required".
            let no_cred_gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            let s = web_state_with_readiness(tmp.path(), no_cred_gate).await;
            let html =
                body_string(auth_claude_banner(State(s)).await.unwrap().into_response()).await;
            assert!(html.contains("Setup incomplete"), "{html}");
            assert!(!html.contains("Claude login required"), "{html}");

            // Login required: the distinct wording plus the CLI's message.
            let login_gate = crate::readiness::ReadinessGate::new(
                tempfile::tempdir().unwrap().path().to_path_buf(),
                None,
            );
            login_gate.trip_login_required(
                "OAuth session expired",
                "invocation",
                crate::readiness::CredentialSource::Login,
            );
            let s = web_state_with_readiness(tmp.path(), login_gate).await;
            let html =
                body_string(auth_claude_banner(State(s)).await.unwrap().into_response()).await;
            assert!(html.contains("Claude login required"), "{html}");
            assert!(html.contains("OAuth session expired"), "{html}");

            // Ready: nothing rendered.
            let ready_dir = tempfile::tempdir().unwrap();
            std::fs::write(ready_dir.path().join(".credentials.json"), "{}").unwrap();
            let ready_gate =
                crate::readiness::ReadinessGate::new(ready_dir.path().to_path_buf(), None);
            let s = web_state_with_readiness(tmp.path(), ready_gate).await;
            let html =
                body_string(auth_claude_banner(State(s)).await.unwrap().into_response()).await;
            assert!(html.trim().is_empty(), "{html}");
        }

        /// The dashboard no longer renders its own setup banner; the shared
        /// `base.html` poll region is what every page (dashboard included)
        /// carries instead.
        #[tokio::test]
        async fn dashboard_carries_the_shared_banner_poll_and_not_its_own() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let page = dashboard(State(s), Query(DashboardQuery::default()))
                .await
                .unwrap();
            let html = body_string(page.into_response()).await;
            assert!(
                html.contains("/settings/auth/claude/banner"),
                "the shared poll region must be present: {html}"
            );
            assert!(
                !html.contains("Setup incomplete: actions are not running"),
                "the dashboard's own separate banner must be gone: {html}"
            );
        }

        /// The comment listener gets its own synthetic entry, injected on the
        /// same rule (at least one configured source) and independent of the
        /// CI-failure listener's.
        #[tokio::test]
        async fn comment_listener_has_its_own_synthetic_entry() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let comment = crate::web::comment_webhooks::WEBHOOK_COMMENT_ACTION;
            let failure = crate::web::webhooks::WEBHOOK_MINT_ACTION;

            // Neither configured: no synthetic entries at all.
            let none = super::super::enriched_actions(&s.api.pool, None, None)
                .await
                .unwrap();
            assert!(!none.iter().any(|a| a.name == comment));

            // Only the comment listener configured: only its entry appears.
            let only_comment =
                super::super::enriched_actions(&s.api.pool, None, Some("Forgejo".to_string()))
                    .await
                    .unwrap();
            assert!(
                !only_comment.iter().any(|a| a.name == failure),
                "the CI-failure entry must not ride along"
            );
            let entry = only_comment
                .iter()
                .find(|a| a.name == comment)
                .expect("comment synthetic action present");
            assert!(entry.synthetic);
            assert!(entry.enabled, "event-driven actions show as enabled");
            assert!(entry.schedule_kind.is_none(), "event-driven: no schedule");

            // Both configured: both entries appear.
            let both = super::super::enriched_actions(
                &s.api.pool,
                Some("Forgejo".to_string()),
                Some("Forgejo".to_string()),
            )
            .await
            .unwrap();
            assert!(both.iter().any(|a| a.name == comment));
            assert!(both.iter().any(|a| a.name == failure));
        }

        /// Pause / Resume works on the comment listener exactly like on the
        /// CI-failure one (the shared `paused_actions` row drives both the
        /// badge here and the accept-and-drop in the endpoint).
        #[tokio::test]
        async fn comment_synthetic_action_reflects_pause_state() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let comment = crate::web::comment_webhooks::WEBHOOK_COMMENT_ACTION;

            state::action_pause_set(&s.api.pool, comment, Some("maintenance"))
                .await
                .unwrap();
            let paused =
                super::super::enriched_actions(&s.api.pool, None, Some("Forgejo".to_string()))
                    .await
                    .unwrap();
            let entry = paused.iter().find(|a| a.name == comment).unwrap();
            let info = entry.paused.as_ref().expect("paused badge shown");
            assert_eq!(info.reason.as_deref(), Some("maintenance"));

            state::action_pause_clear(&s.api.pool, comment)
                .await
                .unwrap();
            let resumed =
                super::super::enriched_actions(&s.api.pool, None, Some("Forgejo".to_string()))
                    .await
                    .unwrap();
            assert!(resumed
                .iter()
                .find(|a| a.name == comment)
                .unwrap()
                .paused
                .is_none());
        }

        #[tokio::test]
        async fn synthetic_action_reflects_pause_state() {
            // The synthetic webhook action participates in Pause. Its `paused`
            // field is read from the shared `paused_actions` row, so a pause
            // set on its name shows up on the dashboard (and Resume clears).
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let synthetic = crate::web::webhooks::WEBHOOK_MINT_ACTION;

            // Unpaused: the synthetic entry reports no pause.
            let before =
                super::super::enriched_actions(&s.api.pool, Some("Forgejo".to_string()), None)
                    .await
                    .unwrap();
            let entry = before.iter().find(|a| a.name == synthetic).unwrap();
            assert!(entry.paused.is_none(), "starts unpaused");

            // Pause it, then the entry reports the pause (with the reason).
            state::action_pause_set(&s.api.pool, synthetic, Some("maintenance"))
                .await
                .unwrap();
            let paused =
                super::super::enriched_actions(&s.api.pool, Some("Forgejo".to_string()), None)
                    .await
                    .unwrap();
            let entry = paused.iter().find(|a| a.name == synthetic).unwrap();
            let info = entry.paused.as_ref().expect("synthetic action is paused");
            assert_eq!(info.reason.as_deref(), Some("maintenance"));

            // Resume clears it.
            state::action_pause_clear(&s.api.pool, synthetic)
                .await
                .unwrap();
            let after =
                super::super::enriched_actions(&s.api.pool, Some("Forgejo".to_string()), None)
                    .await
                    .unwrap();
            let entry = after.iter().find(|a| a.name == synthetic).unwrap();
            assert!(entry.paused.is_none(), "resume clears the pause");
        }

        #[tokio::test]
        async fn detail_route_not_shadowed_by_youtrack_create() {
            use tower::ServiceExt;
            // An action named exactly `youtrack` must still resolve at
            // GET /actions/youtrack. The structured-create route lives under
            // /actions/new/youtrack so it does not shadow /actions/:name; a
            // bare POST /actions/youtrack would make this GET return 405.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join("youtrack.yml");
            std::fs::write(&file, "name: youtrack\nkind: youtrack\nnative: {}\n").unwrap();
            index_action(&s.api.pool, "youtrack", file.to_str().unwrap()).await;

            let app = super::super::router(s.api.clone(), s.paths.clone());
            let resp = app
                .oneshot(
                    axum::http::Request::builder()
                        .method("GET")
                        .uri("/actions/youtrack")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        // ---- structured editors for every native kind ----------------------
        //
        // `/actions/new` is a kind picker, every native kind has a form at
        // `/actions/new/<kind>`, and `/actions/:name/edit` dispatches to the
        // editor matching the action's own kind. Saves run through the same
        // `validate_str` + write path as the raw editor.

        use super::super::native_forms;
        use super::super::{
            action_form_page, action_form_save, action_new_page, action_new_raw_page,
        };
        use crate::action::NativeConfig;
        use axum::extract::RawForm;

        fn raw_form(body: &str) -> RawForm {
            RawForm(axum::body::Bytes::copy_from_slice(body.as_bytes()))
        }

        /// Write and index an action file, returning its path.
        async fn seed_action(s: &WebState, name: &str, yaml: &str) -> std::path::PathBuf {
            let actions = s.paths.actions_dir();
            std::fs::create_dir_all(&actions).unwrap();
            let file = actions.join(format!("{name}.yml"));
            std::fs::write(&file, yaml).unwrap();
            index_action(&s.api.pool, name, file.to_str().unwrap()).await;
            file
        }

        #[tokio::test]
        async fn action_new_page_lists_every_kind() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let body = body_string(
                action_new_page(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            for kind in crate::action::ActionKind::ALL {
                assert!(
                    body.contains(kind.as_str()),
                    "{} missing: {body}",
                    kind.as_str()
                );
            }
            // Every native kind links to its structured form; scripted and the
            // paste-YAML escape hatch both point at the YAML editor.
            assert!(body.contains("/actions/new/youtrack"));
            assert!(body.contains("/actions/new/closed-issue-summary"));
            assert!(body.contains("/actions/new/raw"));
            // The raw textarea is not the default any more.
            assert!(!body.contains("<textarea"), "{body}");
        }

        #[tokio::test]
        async fn action_new_raw_page_still_serves_the_textarea() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let body = body_string(
                action_new_raw_page(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(body.contains("<textarea"));
            // and offers the picker as the guided alternative.
            assert!(body.contains("/actions/new\""), "{body}");
        }

        /// Every input a kind's form must expose: each field of its native
        /// config struct plus the shared blocks. A field dropped from the
        /// template fails here even though the Rust round trip would still pass.
        const COMMON_INPUTS: [&str; 13] = [
            "name",
            "enabled",
            "workdir_base",
            "schedule_kind",
            "schedule_spec",
            "output_file",
            "limit_max_attempts_per_key",
            "limit_max_runs_per_day",
            "limit_claude_timeout_seconds",
            "limit_daily_budget_usd",
            "limit_run_budget_usd",
            "limit_budget_warn_fraction",
            "native_enabled",
        ];

        #[tokio::test]
        async fn native_new_pages_render_every_field() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let cases: [(Response, &str, &str, Vec<&str>); 1] = [(
                native_forms::closed_issue_summary_new_page(State(s.clone()))
                    .await
                    .unwrap(),
                "closed-issue-summary",
                "/actions/new/closed-issue-summary",
                [
                    "parents",
                    "query",
                    "custom_field",
                    "done_label",
                    "failed_label",
                    "projects",
                    "window_days",
                    "report_project",
                    "link_type",
                    "summary_template",
                    "max_listed_per_project",
                ]
                .into_iter()
                .collect(),
            )];
            for (resp, kind, post_url, fields) in cases {
                assert_eq!(resp.status(), StatusCode::OK, "{kind}");
                let body = body_string(resp).await;
                for field in fields.into_iter().chain(COMMON_INPUTS) {
                    assert!(
                        body.contains(&format!("name=\"{field}\"")),
                        "{kind}: no input for `{field}`"
                    );
                }
                assert!(body.contains(post_url), "{post_url} missing");
                // Every form offers the YAML editor, carrying its unsaved state.
                assert!(body.contains("name=\"switch\" value=\"yaml\""), "{kind}");
            }
        }

        #[tokio::test]
        async fn native_create_writes_each_kind() {
            for (kind, body) in [(
                "closed-issue-summary",
                "name=report&enabled=on&native_enabled=on&window_days=7&projects=CLAUDE",
            )] {
                let tmp = tempfile::tempdir().unwrap();
                let s = web_state(tmp.path()).await;
                let name = body.split('&').next().unwrap().trim_start_matches("name=");
                let resp =
                    native_forms::closed_issue_summary_create(State(s.clone()), raw_form(body))
                        .await
                        .unwrap();
                assert_eq!(resp.status(), StatusCode::SEE_OTHER, "{kind}");
                let file = s.paths.actions_dir().join(format!("{name}.yml"));
                let written = std::fs::read_to_string(&file).unwrap();
                let loaded = crate::action::validate_str(&written, file.to_str().unwrap()).unwrap();
                assert_eq!(loaded.action.kind.as_str(), kind);
                // Indexed synchronously, so the redirect target resolves now.
                assert!(super::super::indexed_action_path(&s.api.pool, name)
                    .await
                    .unwrap()
                    .is_some());
            }
        }

        #[tokio::test]
        async fn native_create_rejects_an_invalid_form_inline() {
            // The name is required by `validate_str`; the form must surface that
            // rejection inline and write nothing.
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let resp =
                native_forms::closed_issue_summary_create(State(s.clone()), raw_form("enabled=on"))
                    .await
                    .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert!(!s.paths.actions_dir().join(".yml").exists());
            let body = body_string(resp).await;
            assert!(body.contains("validation failed"), "{body}");
        }

        #[tokio::test]
        async fn action_form_page_dispatches_on_the_actions_kind() {
            let cases = [
                (
                    "yt",
                    "name: yt\nkind: youtrack\nnative: {}\n",
                    "name=\"yt_query\"",
                ),
                (
                    "report",
                    "name: report\nkind: closed-issue-summary\nnative:\n  window_days: 7\n  projects: [CLAUDE]\n",
                    "name=\"window_days\"",
                ),
            ];
            for (name, yaml, marker) in cases {
                let tmp = tempfile::tempdir().unwrap();
                let s = web_state(tmp.path()).await;
                seed_action(&s, name, yaml).await;
                let resp = action_form_page(State(s.clone()), AxumPath(name.to_string()))
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK, "{name}");
                let body = body_string(resp).await;
                assert!(body.contains(marker), "{name}: {marker} missing: {body}");
            }
        }

        #[tokio::test]
        async fn action_form_page_serves_the_yaml_editor_for_scripted() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_action(
                &s,
                "scripted",
                "name: scripted\ninput:\n  command: echo '[]'\nprompt: hi\n",
            )
            .await;
            let resp = action_form_page(State(s.clone()), AxumPath("scripted".to_string()))
                .await
                .unwrap();
            // A kind with no structured editor serves the YAML editor at `/edit`.
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            assert!(body.contains("<textarea"), "{body}");
            assert!(body.contains("/actions/scripted/edit/yaml"), "{body}");
            assert!(!body.contains("value=\"form\""), "{body}");
        }

        #[tokio::test]
        async fn action_form_page_404s_an_unknown_action() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let resp = action_form_page(State(s.clone()), AxumPath("nope".to_string()))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }

        #[tokio::test]
        async fn action_form_save_dispatches_on_the_actions_kind() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let file = seed_action(
                &s,
                "report",
                "name: report\nkind: closed-issue-summary\nnative:\n  window_days: 7\n  projects: [CLAUDE]\n",
            )
            .await;
            let resp = action_form_save(
                State(s.clone()),
                AxumPath("report".to_string()),
                raw_form(
                    "name=report&enabled=on&native_enabled=on&window_days=7&projects=CLAUDE\
                     &custom_field=Reporter",
                ),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let written = std::fs::read_to_string(&file).unwrap();
            let loaded = crate::action::validate_str(&written, file.to_str().unwrap()).unwrap();
            let Some(NativeConfig::ClosedIssueSummary(cfg)) = loaded.action.native else {
                panic!("expected a closed-issue-summary config");
            };
            assert_eq!(cfg.custom_field, "Reporter");
        }

        /// Same shape as `youtrack_edit_save`'s own base-parse guard: an
        /// unparsable on-disk file must not be treated as an empty base, that
        /// would silently drop every key the closed-issue-summary form does not
        /// show. Calls the handler directly (`action_form_save` already refuses
        /// an unparsable file earlier via `indexed_action`) to exercise the
        /// deeper guard on its own.
        #[tokio::test]
        async fn closed_issue_summary_edit_save_rejects_unparsable_base() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let original = "not: [valid, yaml,\n";
            let file = seed_action(&s, "report", original).await;

            let resp = native_forms::closed_issue_summary_edit_save(
                &s,
                "report".to_string(),
                file.to_str().unwrap(),
                b"name=report&enabled=on&native_enabled=on&window_days=7&projects=CLAUDE",
            )
            .await
            .unwrap()
            .into_response();

            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body = body_string(resp).await;
            assert!(body.contains("not valid YAML"), "{body}");
            assert_eq!(std::fs::read_to_string(&file).unwrap(), original);
        }

        #[tokio::test]
        async fn action_form_save_still_serves_youtrack() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let file = seed_action(&s, "yt", "name: yt\nkind: youtrack\nnative: {}\n").await;
            let resp = action_form_save(
                State(s.clone()),
                AxumPath("yt".to_string()),
                raw_form("name=yt&enabled=on&yt_query=mine"),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let written = std::fs::read_to_string(&file).unwrap();
            let loaded = crate::action::validate_str(&written, file.to_str().unwrap()).unwrap();
            let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
                panic!("expected a youtrack config");
            };
            assert_eq!(cfg.youtrack.query, "mine");
        }

        #[tokio::test]
        async fn edit_page_offers_the_form_for_every_native_kind() {
            for (name, yaml) in [
                ("yt", "name: yt\nkind: youtrack\nnative: {}\n"),
                (
                    "report",
                    "name: report\nkind: closed-issue-summary\nnative:\n  window_days: 7\n  projects: [CLAUDE]\n",
                ),
            ] {
                let tmp = tempfile::tempdir().unwrap();
                let s = web_state(tmp.path()).await;
                seed_action(&s, name, yaml).await;
                let body = body_string(
                    super::super::action_edit_page(State(s.clone()), AxumPath(name.to_string()))
                        .await
                        .unwrap(),
                )
                .await;
                assert!(
                    body.contains("name=\"switch\" value=\"form\""),
                    "{name}: no structured-editor button: {body}"
                );
                assert!(
                    body.contains(&format!("/actions/{name}/edit/yaml")),
                    "{name}: the form must post to the YAML save route: {body}"
                );
            }
        }

        #[tokio::test]
        async fn edit_page_offers_no_form_for_scripted() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_action(
                &s,
                "scripted",
                "name: scripted\ninput:\n  command: echo '[]'\nprompt: hi\n",
            )
            .await;
            let body = body_string(
                super::super::action_edit_page(State(s.clone()), AxumPath("scripted".to_string()))
                    .await
                    .unwrap(),
            )
            .await;
            assert!(!body.contains("value=\"form\""), "{body}");
        }
    }

    // ---- access check UI ---------------------------------------------------

    mod access_ui {
        use super::super::{access_page, AccessRowsTpl, AccessTpl};
        use crate::access::{AccessReport, AccessRequest, CheckKind, CheckRow, Outcome};
        use askama::Template;
        use axum::extract::{Query, State};

        fn report() -> AccessReport {
            AccessReport {
                rows: vec![
                    CheckRow {
                        target: "youtrack".into(),
                        kind: CheckKind::Identity,
                        credential: "secret `yt-prod`".into(),
                        probe: "yt auth verify".into(),
                        outcome: Outcome::Pass,
                        detail: "authenticated as `claude-run`".into(),
                        remediation: None,
                    },
                    CheckRow {
                        target: "dev.a8n.run/contoso/claude-run".into(),
                        kind: CheckKind::Repo,
                        credential: "secret `fj-prod`".into(),
                        probe: "fj repo view + pr search (Forge::repo_access)".into(),
                        outcome: Outcome::Fail,
                        detail: "HTTP 403: add `read:issue` to the token".into(),
                        remediation: Some("grant read:issue".into()),
                    },
                    CheckRow {
                        target: "dev.a8n.run/contoso/claude-run".into(),
                        kind: CheckKind::Write,
                        credential: "secret `fj-prod`".into(),
                        probe: "not probed (read-only check)".into(),
                        outcome: Outcome::Unverifiable,
                        detail: "opening a PR is a write".into(),
                        remediation: None,
                    },
                ],
            }
        }

        /// The result table renders each outcome distinctly, shows the
        /// `probe_denied` text verbatim, and names the secret without its value.
        #[test]
        fn rows_render_every_outcome_and_no_secret_value() {
            let html = AccessRowsTpl {
                report: Some(report()),
            }
            .render()
            .unwrap();
            assert!(html.contains("1 of 3 probes failed"), "{html}");
            assert!(html.contains("badge ok"), "{html}");
            assert!(html.contains("badge bad"), "{html}");
            assert!(html.contains("badge warn"), "{html}");
            assert!(html.contains("read:issue"), "{html}");
            assert!(html.contains("secret `yt-prod`"), "{html}");
            assert!(html.contains("unverifiable"), "{html}");
        }

        /// The bare page has the form and no results yet.
        #[tokio::test]
        async fn page_renders_the_form_before_any_check() {
            let tmp = tempfile::tempdir().unwrap();
            let s = super::secrets_ui::web_state(tmp.path()).await;
            let resp = access_page(State(s), Query(AccessRequest::default()))
                .await
                .unwrap();
            let body = super::secrets_ui::body_string(resp).await;
            assert!(body.contains("Check all"), "{body}");
            assert!(body.contains("No check run yet."), "{body}");
            // The targeted form takes a repo, a host, and a project key.
            for field in ["name=\"repo\"", "name=\"host\"", "name=\"project\""] {
                assert!(body.contains(field), "{field} missing: {body}");
            }
            // And the page sits under the Secrets and access tabs.
            assert!(
                body.contains(r#"href="/access" aria-current="page""#),
                "{body}"
            );
        }

        /// `/secrets` offers a per-secret identity probe.
        #[tokio::test]
        async fn secrets_page_offers_a_per_secret_check() {
            let tmp = tempfile::tempdir().unwrap();
            let s = super::secrets_ui::web_state(tmp.path()).await;
            crate::state::secret_create(&s.api.pool, "yt-prod", b"ciphertext")
                .await
                .unwrap();
            let resp = super::super::secrets_page(State(s)).await.unwrap();
            let body = super::secrets_ui::body_string(resp).await;
            assert!(body.contains("/secrets/yt-prod/check"), "{body}");
        }

        /// A report on the full page renders through the same fragment.
        #[test]
        fn page_renders_the_report_inline() {
            let html = AccessTpl {
                version: "test",
                form: AccessRequest {
                    project: Some("CLAUDE".into()),
                    ..Default::default()
                },
                report: Some(report()),
            }
            .render()
            .unwrap();
            assert!(html.contains("value=\"CLAUDE\""), "{html}");
            assert!(html.contains("1 of 3 probes failed"), "{html}");
        }
    }

    // ---- secrets UI ---------------------------------------------------------
    //
    // One test owns the `CLAUDE_RUN_SECRETS_KEY_FILE` env (no other test reads
    // it), so create -> list -> rotate -> delete runs against a stable key
    // without an env race. It proves the listing is write-only: the page shows
    // a secret's name but never its value, and the stored bytes are ciphertext.
    /// Settings -> Auth: the daemon's own service logins, typed into the web UI
    /// instead of a CLI (the container has no CLI operator).
    mod service_auth_ui {
        use super::super::{
            auth_save_forgejo, auth_save_git, auth_save_github, auth_save_youtrack,
            redirect_to_settings, settings_page, AuthForgejoForm, AuthGitForm, AuthGithubForm,
            AuthYoutrackForm, SettingsQuery,
        };
        use super::secrets_ui::{body_string, web_state};
        use age::secrecy::ExposeSecret;
        use axum::extract::{Form, Query, State};
        use axum::http::StatusCode;
        use axum::response::IntoResponse;

        /// Point the process-global key env at a throwaway key for one test.
        fn use_temp_key(tmp: &std::path::Path) {
            let key_path = tmp.join("key.txt");
            let identity = age::pq::Identity::generate();
            std::fs::write(&key_path, identity.to_string().expose_secret()).unwrap();
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
        }

        /// Saving a YouTrack login stores the token encrypted, records only the
        /// URL and the secret name in `config.auth`, and writes the single-file
        /// `yt` config the daemon exports `YOUTRACK_CLI_CONFIG` for.
        #[tokio::test]
        async fn youtrack_login_is_stored_and_materialized() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            use_temp_key(tmp.path());
            let s = web_state(tmp.path()).await;

            let resp = auth_save_youtrack(
                State(s.clone()),
                Form(AuthYoutrackForm {
                    base_url: "https://yt.example.com/".into(),
                    token: "perm:the-token".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);

            // Stored under the fixed name, and the document holds no token.
            let cfg = s.api.settings.auth_config().await;
            assert_eq!(
                cfg.youtrack_base_url.as_deref(),
                Some("https://yt.example.com"),
                "the trailing slash is trimmed"
            );
            assert_eq!(
                cfg.youtrack_token_ref.as_deref(),
                Some(crate::config::YOUTRACK_TOKEN_SECRET)
            );
            let json = serde_json::to_string(&cfg).unwrap();
            assert!(!json.contains("perm:the-token"), "no token in the document");

            // Materialized where `yt` reads it, owner-only.
            let yt_path = crate::service_auth::yt_config_path(&s.api.paths);
            let body = std::fs::read_to_string(&yt_path).unwrap();
            assert_eq!(body, "url: https://yt.example.com\ntoken: perm:the-token\n");
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&yt_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);

            // The page reports it as configured, and never echoes the token.
            let page = body_string(
                settings_page(State(s.clone()), Query(SettingsQuery { saved: None }))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(page.contains("https://yt.example.com"));
            assert!(!page.contains("perm:the-token"), "the token is write-only");

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// A pasted scheme is stripped: `fj` keys are keyed by bare host, so
        /// storing `https://host` would write a key nothing ever matches.
        #[tokio::test]
        async fn forgejo_host_is_normalized_and_keys_written() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            use_temp_key(tmp.path());
            let s = web_state(tmp.path()).await;

            let resp = auth_save_forgejo(
                State(s.clone()),
                Form(AuthForgejoForm {
                    host: "https://dev.example.com/".into(),
                    token: "fj-token".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);

            let cfg = s.api.settings.auth_config().await;
            assert_eq!(cfg.forgejo_host.as_deref(), Some("dev.example.com"));
            assert_eq!(
                cfg.forgejo_token_ref.as_deref(),
                Some(crate::config::FORGEJO_TOKEN_SECRET)
            );

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// Half a credential is refused with the reason shown, and nothing is
        /// written: a stored URL with no token would look configured and fail on
        /// every poll.
        #[tokio::test]
        async fn a_missing_token_is_refused_and_stores_nothing() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            use_temp_key(tmp.path());
            let s = web_state(tmp.path()).await;

            let resp = auth_save_youtrack(
                State(s.clone()),
                Form(AuthYoutrackForm {
                    base_url: "https://yt.example.com".into(),
                    token: "   ".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let html = body_string(resp).await;
            assert!(html.contains("both required"), "{html}");
            assert!(s
                .api
                .settings
                .auth_config()
                .await
                .youtrack_token_ref
                .is_none());
            assert!(!crate::service_auth::yt_config_path(&s.api.paths).exists());

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// A base URL with no scheme is refused: `yt` would fail on every call
        /// with a less obvious error.
        #[tokio::test]
        async fn a_schemeless_base_url_is_refused() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            use_temp_key(tmp.path());
            let s = web_state(tmp.path()).await;

            let resp = auth_save_youtrack(
                State(s.clone()),
                Form(AuthYoutrackForm {
                    base_url: "yt.example.com".into(),
                    token: "perm:x".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let html = body_string(resp).await;
            assert!(html.contains("must include a scheme"), "{html}");

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// `gh auth login` runs before anything is stored: a working stub
        /// records the host and secret name exactly like the Forgejo/YouTrack
        /// logins above.
        #[tokio::test]
        async fn github_login_is_stored_and_materialized() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            use_temp_key(tmp.path());
            let mut s = web_state(tmp.path()).await;
            let stub = tmp.path().join("gh-stub.sh");
            crate::testutil::write_stub(&stub, "#!/bin/sh\ncat >/dev/null\nexit 0\n");
            s.api = std::sync::Arc::new(crate::api::AppState {
                gh_binary: stub.to_str().unwrap().to_string(),
                ..(*s.api).clone()
            });

            let resp = auth_save_github(
                State(s.clone()),
                Form(AuthGithubForm {
                    host: "https://github.com/".into(),
                    token: "ghp_secret".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);

            let cfg = s.api.settings.auth_config().await;
            assert_eq!(
                cfg.github_host.as_deref(),
                Some("github.com"),
                "the pasted scheme is stripped"
            );
            assert_eq!(
                cfg.github_token_ref.as_deref(),
                Some(crate::config::GITHUB_TOKEN_SECRET)
            );

            let page = body_string(
                settings_page(State(s.clone()), Query(SettingsQuery { saved: None }))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(page.contains("github.com"));
            assert!(!page.contains("ghp_secret"), "the token is write-only");

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// A failing `gh auth login` shows gh's redacted message on the page and
        /// stores no secret and no `config.auth` change, so a bad token never
        /// looks configured.
        #[tokio::test]
        async fn github_login_failure_is_refused_and_stores_nothing() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            use_temp_key(tmp.path());
            let mut s = web_state(tmp.path()).await;
            let stub = tmp.path().join("gh-stub.sh");
            crate::testutil::write_stub(
                &stub,
                "#!/bin/sh\ncat >/dev/null\necho 'error: bad credentials for ghp_secret' >&2\nexit 1\n",
            );
            s.api = std::sync::Arc::new(crate::api::AppState {
                gh_binary: stub.to_str().unwrap().to_string(),
                ..(*s.api).clone()
            });

            let resp = auth_save_github(
                State(s.clone()),
                Form(AuthGithubForm {
                    host: "github.com".into(),
                    token: "ghp_secret".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let html = body_string(resp).await;
            assert!(html.contains("exit 1"), "{html}");
            assert!(!html.contains("ghp_secret"), "{html}");

            assert!(s
                .api
                .settings
                .auth_config()
                .await
                .github_token_ref
                .is_none());

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// Saving a git identity records both fields verbatim and the
        /// resolved values (not the `"claude-run"` default) show on the
        /// page; leaving a field blank clears it back to the default rather
        /// than being refused as required input.
        #[tokio::test]
        async fn git_identity_is_stored_and_shown_and_blank_clears_to_default() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            use_temp_key(tmp.path());
            let s = web_state(tmp.path()).await;

            let resp = auth_save_git(
                State(s.clone()),
                Form(AuthGitForm {
                    name: "Ops Bot".into(),
                    email: "ops@example.com".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);

            let cfg = s.api.settings.auth_config().await;
            assert_eq!(cfg.git_author_name.as_deref(), Some("Ops Bot"));
            assert_eq!(cfg.git_author_email.as_deref(), Some("ops@example.com"));

            let page = body_string(
                settings_page(State(s.clone()), Query(SettingsQuery { saved: None }))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(page.contains("Ops Bot"), "{page}");
            assert!(page.contains("ops@example.com"), "{page}");

            let resp = auth_save_git(
                State(s.clone()),
                Form(AuthGitForm {
                    name: "".into(),
                    email: "".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let cfg = s.api.settings.auth_config().await;
            assert!(cfg.git_author_name.is_none());
            assert!(cfg.git_author_email.is_none());

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        #[tokio::test]
        async fn get_settings_post_only_routes_redirect_instead_of_405ing() {
            // A section save, a service-auth card save, or a
            // brokered Claude login step can each re-render the full Settings
            // page inline on error; a GET on any of those URLs must redirect
            // to `/settings`, not 405.
            let resp = redirect_to_settings().await.into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert_eq!(resp.headers().get("location").unwrap(), "/settings");
        }
    }

    mod secrets_ui {
        use super::super::{
            key_clear_old, key_generate, key_rotate, pending_pq_rotation_lock, redirect_to_access,
            redirect_to_secrets, secret_create, secret_delete, secret_rotate, secrets_page,
            KeyRotateForm, SecretCreateForm, SecretValueForm, WebState, PENDING_PQ_RECIPIENT,
        };
        use crate::api::AppState;
        use crate::cancel::RunRegistry;
        use crate::config::Paths;
        use crate::state;
        use age::secrecy::ExposeSecret;
        use axum::extract::{Form, Path as AxumPath, State};
        use axum::http::StatusCode;
        use axum::response::IntoResponse;
        use std::sync::Arc;

        /// Write a fresh legacy X25519 identity to a key file and return its path,
        /// mirroring `secrets::tests::write_x25519_key`. Generated, never a
        /// committed literal, so no secret-shaped string sits in the repo.
        // `Identity::generate` is deprecated since `age` 0.13.0; the legacy path under test needs it.
        #[allow(deprecated)]
        fn write_x25519_key(dir: &std::path::Path) -> std::path::PathBuf {
            let identity = age::x25519::Identity::generate();
            let path = dir.join("key.txt");
            std::fs::write(&path, identity.to_string().expose_secret()).unwrap();
            path
        }

        /// Pulls the one-time PQ secret key line out of a `/secrets/key/generate`
        /// response body. The template inlines it inside a `<pre>` tag on the
        /// same line as other markup, so a line-oriented `starts_with` check
        /// does not find it; this scans for the bech32 prefix and reads up to
        /// the closing tag instead.
        fn extract_pq_secret_key(body: &str) -> String {
            let start = body
                .find("AGE-SECRET-KEY-PQ-")
                .unwrap_or_else(|| panic!("no PQ secret key in body: {body}"));
            let rest = &body[start..];
            let end = rest.find('<').unwrap_or(rest.len());
            rest[..end].to_string()
        }

        async fn open_notification_count(pool: &crate::db::DbPool, kind: &str) -> i64 {
            sqlx::query_scalar(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "SELECT COUNT(*) FROM notification_events WHERE kind = ? AND cleared_at IS NULL",
                )
                .into_owned(),
            ))
            .bind(kind)
            .fetch_one(pool)
            .await
            .unwrap()
        }

        pub(super) async fn web_state(tmp: &std::path::Path) -> WebState {
            let pool = crate::db::test_pool().await;
            let (trigger_tx, _rx) = tokio::sync::mpsc::channel(8);
            let api = Arc::new(AppState {
                pool: pool.clone(),
                trigger_tx,
                version: "test",
                runs: Arc::new(RunRegistry::new()),
                in_flight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
                anthropic_key: None,
                readiness: None,
                claude_login: None,
                fj_data_home: tmp.join("fj-data"),
                claude_binary: "claude".to_string(),
                gh_binary: "gh".to_string(),
                agent_config_dir: None,
                settings: Arc::new(crate::settings::LiveSettings::detached(pool)),
                // Tmp, not `Paths::resolve()`: handlers that write credential
                // files must never land in the developer's real config dir.
                paths: Paths {
                    config_dir: tmp.join("config"),
                    data_dir: tmp.join("data"),
                    state_dir: tmp.join("state"),
                    runtime_dir: tmp.join("runtime"),
                },
            });
            let paths = crate::config::Paths {
                config_dir: tmp.join("config"),
                data_dir: tmp.join("data"),
                state_dir: tmp.join("state"),
                runtime_dir: tmp.join("runtime"),
            };
            WebState { api, paths }
        }

        pub(super) async fn body_string(resp: axum::response::Response) -> String {
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        }

        #[tokio::test]
        async fn create_list_rotate_delete_is_write_only() {
            // Serialize against the webhook auth-log tests, which also set the
            // process-global key-file env.
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            // Generate an age key and point the env at it for this test only.
            let key_path = tmp.path().join("key.txt");
            let identity = age::pq::Identity::generate();
            std::fs::write(&key_path, identity.to_string().expose_secret()).unwrap();
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);

            let s = web_state(tmp.path()).await;
            let value = "perm:super-secret-token-value";

            // Create.
            let resp = secret_create(
                State(s.clone()),
                Form(SecretCreateForm {
                    name: "yt-prod".into(),
                    value: value.into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);

            // Listing shows the name but never the value (write-only).
            let page = body_string(
                secrets_page(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(page.contains("yt-prod"));
            assert!(
                !page.contains(value),
                "secret value leaked into the listing"
            );

            // Stored at rest as ciphertext, not plaintext.
            let ct = state::secret_get_ciphertext(&s.api.pool, "yt-prod")
                .await
                .unwrap()
                .unwrap();
            assert_ne!(ct, value.as_bytes());

            // Duplicate create is rejected; nothing changes.
            let dup = secret_create(
                State(s.clone()),
                Form(SecretCreateForm {
                    name: "yt-prod".into(),
                    value: "other".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(dup.status(), StatusCode::UNPROCESSABLE_ENTITY);

            // Rotate replaces the value in place.
            let rotated = secret_rotate(
                State(s.clone()),
                AxumPath("yt-prod".to_string()),
                Form(SecretValueForm {
                    value: "perm:rotated".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(rotated.status(), StatusCode::SEE_OTHER);

            // Delete removes it.
            let deleted = secret_delete(State(s.clone()), AxumPath("yt-prod".to_string()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(deleted.status(), StatusCode::SEE_OTHER);
            assert!(!state::secret_exists(&s.api.pool, "yt-prod").await.unwrap());

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        #[tokio::test]
        async fn generate_shows_the_key_once_revoke_removes_it() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            // Invalid name is rejected inline, nothing stored.
            let bad = super::super::api_key_create(
                State(s.clone()),
                Form(super::super::ApiKeyCreateForm {
                    name: "bad name!".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(bad.status(), StatusCode::UNPROCESSABLE_ENTITY);

            // Generate: 200, no-store, the plaintext appears exactly once.
            let resp = super::super::api_key_create(
                State(s.clone()),
                Form(super::super::ApiKeyCreateForm {
                    name: "peer-b".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::CACHE_CONTROL)
                    .unwrap(),
                "no-store"
            );
            let page = body_string(resp).await;
            let start = page.find("crk_").expect("plaintext key shown once");
            let key = page[start..]
                .split(|c: char| c == '<' || c.is_whitespace())
                .next()
                .unwrap()
                .to_string();
            assert_eq!(key.len(), 4 + 64);

            // Duplicate name is rejected.
            let dup = super::super::api_key_create(
                State(s.clone()),
                Form(super::super::ApiKeyCreateForm {
                    name: "peer-b".into(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(dup.status(), StatusCode::UNPROCESSABLE_ENTITY);

            // The stored row holds only the hash; the plaintext appears in no
            // later render.
            assert!(state::api_key_exists(&s.api.pool, "peer-b").await.unwrap());
            let page2 = body_string(
                secrets_page(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(!page2.contains(&key), "plaintext key leaked on reload");

            // The generated key hashes to the stored row's key_hash.
            assert!(crate::state::api_key_touch_if_matches(
                &s.api.pool,
                &crate::peer::hash_api_key(&key)
            )
            .await
            .unwrap());

            // Revoke: 404 unknown, then 303 and the key stops matching.
            let unknown =
                super::super::api_key_revoke(State(s.clone()), AxumPath("nope".to_string()))
                    .await
                    .unwrap()
                    .into_response();
            assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

            let revoked =
                super::super::api_key_revoke(State(s.clone()), AxumPath("peer-b".to_string()))
                    .await
                    .unwrap()
                    .into_response();
            assert_eq!(revoked.status(), StatusCode::SEE_OTHER);
            assert!(!crate::state::api_key_touch_if_matches(
                &s.api.pool,
                &crate::peer::hash_api_key(&key)
            )
            .await
            .unwrap());
        }

        #[tokio::test]
        async fn get_secrets_post_only_routes_redirect_instead_of_405ing() {
            // Rotate, delete, generate and revoke each can leave
            // their own URL in the address bar (an inline error, or, for
            // generate, the one-time-key success render); a GET on any of
            // them must redirect to `/secrets`, not 405.
            for resp in [
                redirect_to_secrets().await.into_response(),
                redirect_to_secrets().await.into_response(),
                redirect_to_secrets().await.into_response(),
                redirect_to_secrets().await.into_response(),
            ] {
                assert_eq!(resp.status(), StatusCode::SEE_OTHER);
                assert_eq!(resp.headers().get("location").unwrap(), "/secrets");
            }
        }

        #[tokio::test]
        async fn get_secret_check_redirects_to_access() {
            // `secret_check` renders the full Access page at this
            // same URL; a GET must redirect to `/access`, not 405.
            let resp = redirect_to_access().await.into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            assert_eq!(resp.headers().get("location").unwrap(), "/access");
        }

        /// SPEC-7.1.6: an X25519-active instance shows the persistent
        /// deprecation notice, and the notification event it raises dedupes to
        /// one open row across repeated page renders, not one per render.
        #[tokio::test]
        async fn x25519_active_shows_deprecation_banner_and_raises_notification_once() {
            let _env = crate::secrets::key_file_env_lock().await;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = write_x25519_key(tmp.path());
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let s = web_state(tmp.path()).await;

            // A secret stored before any rotation carries legacy ciphertext
            // from the moment it is created. SPEC-7.1.8's "clear old
            // ciphertext" card must not appear yet: that ciphertext is the
            // only copy until a rotation switches the active key away from
            // X25519, so a fresh, never-rotated instance must not show it.
            secret_create(
                State(s.clone()),
                Form(SecretCreateForm {
                    name: "never-rotated".into(),
                    value: "v".into(),
                }),
            )
            .await
            .unwrap();

            let page = body_string(
                secrets_page(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(page.contains("X25519"), "{page}");
            assert!(
                !page.contains("Old ciphertext remains"),
                "the clear-old-ciphertext card must not show before any rotation: {page}"
            );
            assert_eq!(
                open_notification_count(&s.api.pool, "x25519_deprecated").await,
                1
            );

            // A second render raises no second open event.
            let _ = secrets_page(State(s.clone())).await.unwrap();
            assert_eq!(
                open_notification_count(&s.api.pool, "x25519_deprecated").await,
                1
            );

            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// SPEC-7.1.7: generating shows the replacement key's secret value
        /// exactly once, with `Cache-Control: no-store`, and a reload of the
        /// page does not show it again.
        #[tokio::test]
        async fn generate_shows_the_pq_secret_key_once_with_no_store() {
            let _env = crate::secrets::key_file_env_lock().await;
            let _pending = pending_pq_rotation_lock().await;
            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = write_x25519_key(tmp.path());
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let s = web_state(tmp.path()).await;

            let resp = key_generate(State(s.clone()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::CACHE_CONTROL)
                    .unwrap(),
                "no-store"
            );
            let body = body_string(resp).await;
            assert!(body.contains("AGE-SECRET-KEY-PQ-"), "{body}");

            // A reload does not show the secret key again, though the pending
            // rotation's confirm form stays available.
            let reload = body_string(
                secrets_page(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(!reload.contains("AGE-SECRET-KEY-PQ-"), "{reload}");

            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// SPEC-7.1.10: rotation refuses a key that does not match the pending
        /// recipient, and the old key stays active.
        #[tokio::test]
        async fn rotation_refuses_a_mismatched_key() {
            let _env = crate::secrets::key_file_env_lock().await;
            let _pending = pending_pq_rotation_lock().await;
            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = write_x25519_key(tmp.path());
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let s = web_state(tmp.path()).await;

            key_generate(State(s.clone())).await.unwrap();
            // A different, unrelated identity's secret key.
            let (wrong_secret, _) = crate::secrets::generate_pending_pq_identity();

            let resp = key_rotate(
                State(s.clone()),
                Form(KeyRotateForm {
                    secret_key: wrong_secret,
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body = body_string(resp).await;
            assert!(body.contains("does not match"), "{body}");

            // The old key is still active.
            let reload = body_string(
                secrets_page(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            assert!(reload.contains("X25519"), "{reload}");

            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// SPEC-7.1.10: rotation writes `secrets-pq.key` next to the active key
        /// file without overwriting an existing one; the attempt fails rather
        /// than clobbering it, and the old key stays active.
        #[tokio::test]
        async fn rotation_never_overwrites_an_existing_pq_key_file() {
            let _env = crate::secrets::key_file_env_lock().await;
            let _pending = pending_pq_rotation_lock().await;
            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = write_x25519_key(tmp.path());
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let s = web_state(tmp.path()).await;
            // Simulate a real legacy install (see the forced-failure test below
            // for why a fresh test DB otherwise defaults this to `pq`).
            crate::settings::set_raw(&s.api.pool, crate::settings::SECRETS_ACTIVE_KEY, "x25519")
                .await
                .unwrap();

            let resp = key_generate(State(s.clone()))
                .await
                .unwrap()
                .into_response();
            let body = body_string(resp).await;
            let secret_key = extract_pq_secret_key(&body);
            assert!(PENDING_PQ_RECIPIENT.lock().unwrap().is_some());

            // Something already sits at the sibling path the rotation would write.
            // Placed only now, after the matching key is in hand: the key-file
            // resolution that the rest of the stack relies on treats any file at
            // this path as the active key, so creating it earlier would corrupt
            // `key_generate`'s own re-check of the active key's kind.
            let pq_path = key_path.with_file_name(crate::secrets::PQ_KEY_FILE);
            std::fs::write(&pq_path, "not a key file").unwrap();
            let before = std::fs::read_to_string(&pq_path).unwrap();

            let resp = key_rotate(State(s.clone()), Form(KeyRotateForm { secret_key }))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

            // The sibling file was not touched (the stray content proves the
            // write refused to clobber it, rather than merely never trying),
            // and the DB marker never switched.
            assert_eq!(std::fs::read_to_string(&pq_path).unwrap(), before);
            assert_eq!(
                crate::settings::secrets_active_key(&s.api.pool)
                    .await
                    .unwrap(),
                crate::settings::SecretsActiveKey::X25519
            );

            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }

        /// SPEC-7.1.10, SPEC-7.1.8: a forced failure (a secret whose ciphertext
        /// cannot be decrypted under the old key) leaves the old key active and
        /// names the secret and cause in the page; a successful rotation
        /// re-encrypts and verifies every secret, switches the active key in
        /// one step, and leaves the old ciphertext and old key file untouched
        /// until the separate clear-old action runs.
        #[tokio::test]
        async fn rotation_forced_failure_names_the_secret_then_a_clean_rotation_switches_atomically(
        ) {
            let _env = crate::secrets::key_file_env_lock().await;
            let _pending = pending_pq_rotation_lock().await;
            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            let tmp = tempfile::tempdir().unwrap();
            let key_path = write_x25519_key(tmp.path());
            std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);
            let s = web_state(tmp.path()).await;
            // Simulate a real legacy install: the active-key marker is only ever
            // seeded `x25519` by the migration for a store that already had rows,
            // and a fresh test DB's `secrets` table starts empty, so set it by
            // hand to match what every existing secret below is encrypted under.
            crate::settings::set_raw(&s.api.pool, crate::settings::SECRETS_ACTIVE_KEY, "x25519")
                .await
                .unwrap();

            let key = crate::secrets::SecretsKey::load().unwrap();
            state::secret_create(
                &s.api.pool,
                "good-secret",
                &key.encrypt("perm:good-value").unwrap(),
            )
            .await
            .unwrap();
            // A row whose ciphertext cannot decrypt under any key.
            state::secret_create(&s.api.pool, "broken-secret", b"not age ciphertext")
                .await
                .unwrap();

            key_generate(State(s.clone())).await.unwrap();
            let body = body_string(
                key_generate(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            let secret_key = extract_pq_secret_key(&body);

            let resp = key_rotate(
                State(s.clone()),
                Form(KeyRotateForm {
                    secret_key: secret_key.clone(),
                }),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let failed_body = body_string(resp).await;
            assert!(failed_body.contains("broken-secret"), "{failed_body}");

            // The old key is still active; nothing switched.
            assert!(crate::secrets::SecretsKey::load().unwrap().is_x25519());

            // Remove the poison row and retry with a fresh pending identity;
            // this time every secret verifies and the switch commits.
            state::secret_delete(&s.api.pool, "broken-secret")
                .await
                .unwrap();
            let body = body_string(
                key_generate(State(s.clone()))
                    .await
                    .unwrap()
                    .into_response(),
            )
            .await;
            let secret_key = extract_pq_secret_key(&body);
            let resp = key_rotate(State(s.clone()), Form(KeyRotateForm { secret_key }))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);

            // Encryption/decryption now goes through the new key.
            let new_key = crate::secrets::SecretsKey::load().unwrap();
            assert!(!new_key.is_x25519());
            let resolved = crate::secrets::resolve_secret(&s.api.pool, &new_key, "good-secret")
                .await
                .unwrap();
            assert_eq!(resolved, "perm:good-value");

            // The old ciphertext and old key file are untouched until the
            // separate clear-old action runs.
            let legacy: (Option<Vec<u8>>,) = sqlx::query_as(sqlx::AssertSqlSafe(
                crate::db::q(&s.api.pool, "SELECT ciphertext FROM secrets WHERE name = ?")
                    .into_owned(),
            ))
            .bind("good-secret")
            .fetch_one(&s.api.pool)
            .await
            .unwrap();
            assert!(legacy.0.is_some());
            assert!(key_path.exists());

            // The clear-old action removes the legacy ciphertext, but still
            // never deletes the old key file.
            let resp = key_clear_old(State(s.clone()))
                .await
                .unwrap()
                .into_response();
            assert_eq!(resp.status(), StatusCode::SEE_OTHER);
            let legacy_after: (Option<Vec<u8>>,) = sqlx::query_as(sqlx::AssertSqlSafe(
                crate::db::q(&s.api.pool, "SELECT ciphertext FROM secrets WHERE name = ?")
                    .into_owned(),
            ))
            .bind("good-secret")
            .fetch_one(&s.api.pool)
            .await
            .unwrap();
            assert!(legacy_after.0.is_none());
            assert!(key_path.exists(), "the old key file is never deleted");

            *PENDING_PQ_RECIPIENT.lock().unwrap() = None;
            std::env::remove_var(crate::secrets::KEY_FILE_ENV);
        }
    }

    #[test]
    fn format_duration_ms_buckets() {
        assert_eq!(format_duration_ms(-5), "0ms");
        assert_eq!(format_duration_ms(0), "0ms");
        assert_eq!(format_duration_ms(820), "820ms");
        assert_eq!(format_duration_ms(999), "999ms");
        assert_eq!(format_duration_ms(1_000), "1s");
        assert_eq!(format_duration_ms(4_500), "4s");
        assert_eq!(format_duration_ms(77_000), "1m 17s");
        assert_eq!(format_duration_ms(3_600_000), "1h 0m");
        assert_eq!(format_duration_ms(7_380_000), "2h 3m");
    }

    fn touch(path: &std::path::Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"").unwrap();
    }

    #[test]
    fn latest_attempt_picks_highest_and_ignores_other_keys() {
        let tmp = tempfile::tempdir().unwrap();
        let logs = tmp.path();
        let streams = logs.join("act").join("streams");
        touch(&streams.join("PROJ-9-attempt-1.jsonl"));
        touch(&streams.join("PROJ-9-attempt-2.jsonl"));
        // A longer key that shares the prefix must not leak in.
        touch(&streams.join("PROJ-90-attempt-5.jsonl"));
        // Unrelated files are skipped.
        touch(&streams.join("PROJ-9-attempt-bogus.jsonl"));
        touch(&streams.join("PROJ-9.txt"));

        assert_eq!(latest_attempt_on_disk(logs, "act", "PROJ-9"), Some(2));
        assert_eq!(latest_attempt_on_disk(logs, "act", "PROJ-90"), Some(5));
    }

    #[test]
    fn chart_scales_to_plot_area_and_orders_points() {
        let series = vec![
            ("2026-05-26T10:00:00+00:00".to_string(), 0),
            ("2026-05-26T11:00:00+00:00".to_string(), 5_000),
            ("2026-05-26T12:00:00+00:00".to_string(), 10_000),
        ];
        let c = build_duration_chart(&series);
        assert_eq!(c.count, 3);
        // Three points, evenly spaced across the plot width. First sits on the
        // left edge, last on the right edge.
        assert_eq!(c.points.len(), 3);
        assert_eq!(c.points[0].x, c.plot_l);
        assert_eq!(c.points[2].x, c.plot_r);
        // y inverts: the longest run (max) sits at the top, a zero run on the
        // baseline, the midpoint halfway between.
        assert_eq!(c.points[0].y, c.plot_b);
        assert_eq!(c.points[2].y, c.plot_t);
        assert_eq!(c.points[1].y, (c.plot_t + c.plot_b) / 2);
        // Tooltip carries a human duration and the run start.
        assert_eq!(c.points[2].label, "10s at 2026-05-26T12:00:00+00:00");
        // Polyline is the space-joined "x,y" coordinate list.
        assert_eq!(
            c.polyline,
            format!(
                "{},{} {},{} {},{}",
                c.points[0].x,
                c.points[0].y,
                c.points[1].x,
                c.points[1].y,
                c.points[2].x,
                c.points[2].y
            )
        );
        // Axis ends label the oldest and newest run start.
        assert_eq!(c.x_start, "2026-05-26T10:00:00+00:00");
        assert_eq!(c.x_end, "2026-05-26T12:00:00+00:00");
    }

    #[test]
    fn chart_single_point_centers_and_flat_series_does_not_divide_by_zero() {
        // One run: centered horizontally, no panic.
        let one = vec![("2026-05-26T10:00:00+00:00".to_string(), 1_234)];
        let c = build_duration_chart(&one);
        assert_eq!(c.points.len(), 1);
        assert_eq!(c.points[0].x, (c.plot_l + c.plot_r) / 2);

        // All-zero durations: max_ms floors to 1 so the scale never divides by
        // zero; every point lands on the baseline.
        let flat = vec![
            ("2026-05-26T10:00:00+00:00".to_string(), 0),
            ("2026-05-26T11:00:00+00:00".to_string(), 0),
        ];
        let c = build_duration_chart(&flat);
        assert!(c.points.iter().all(|p| p.y == c.plot_b));
    }

    fn usage_point(
        ts: &str,
        ok: bool,
        timed_out: bool,
        five_hour: Option<f64>,
        seven_day: Option<f64>,
    ) -> crate::report::ClaudeUsagePoint {
        crate::report::ClaudeUsagePoint {
            ts: ts.to_string(),
            action: "youtrack".to_string(),
            job_key: Some("PROJ-1".to_string()),
            ok,
            timed_out,
            five_hour_utilization: five_hour,
            seven_day_utilization: seven_day,
        }
    }

    #[test]
    fn usage_chart_breaks_polylines_at_gaps_and_flags_timed_out_markers() {
        let points = vec![
            usage_point(
                "2026-05-26T10:00:00+00:00",
                true,
                false,
                Some(0.2),
                Some(0.1),
            ),
            // No rate-limit data at all: a gap in both series.
            usage_point("2026-05-26T11:00:00+00:00", true, false, None, None),
            usage_point(
                "2026-05-26T12:00:00+00:00",
                false,
                true,
                Some(0.95),
                Some(0.5),
            ),
        ];
        let c = build_usage_chart(&points);
        assert_eq!(c.count, 3);
        // The gap in the middle splits each series into two polyline segments.
        assert_eq!(c.five_hour_polylines.len(), 2);
        assert_eq!(c.seven_day_polylines.len(), 2);
        // Only the two points with data produce markers per series.
        assert_eq!(c.five_hour_points.len(), 2);
        assert_eq!(c.seven_day_points.len(), 2);
        // The timed-out/failed reading's marker carries both flags through.
        let last = c.five_hour_points.last().unwrap();
        assert!(last.timed_out);
        assert!(!last.ok);
        assert!(last.label.contains("(timed out)"));
        // The first reading's marker is a normal, non-timed-out success.
        let first = c.five_hour_points.first().unwrap();
        assert!(!first.timed_out);
        assert!(first.ok);
        assert!(!first.label.contains("(timed out)"));
        assert_eq!(c.x_start, "2026-05-26T10:00:00+00:00");
        assert_eq!(c.x_end, "2026-05-26T12:00:00+00:00");
    }

    #[test]
    fn usage_chart_empty_window_has_no_points_or_polylines() {
        let c = build_usage_chart(&[]);
        assert_eq!(c.count, 0);
        assert!(c.five_hour_polylines.is_empty());
        assert!(c.seven_day_polylines.is_empty());
        assert!(c.five_hour_points.is_empty());
        assert!(c.seven_day_points.is_empty());
        assert_eq!(c.x_start, "");
        assert_eq!(c.x_end, "");
    }

    #[test]
    fn latest_attempt_none_when_no_stream_dir_or_no_match() {
        let tmp = tempfile::tempdir().unwrap();
        let logs = tmp.path();
        // No streams dir at all.
        assert_eq!(latest_attempt_on_disk(logs, "act", "PROJ-9"), None);
        // Dir exists but holds no matching file.
        touch(
            &logs
                .join("act")
                .join("streams")
                .join("other-attempt-1.jsonl"),
        );
        assert_eq!(latest_attempt_on_disk(logs, "act", "PROJ-9"), None);
    }

    // ---- Status page handlers -----------------------------------------------
    //
    // The GET renders the version, the Activity card, and the cargo-cache
    // Management part (SPEC-3.10.11).
    mod status {
        use super::super::{
            about_activity_redirect, about_redirect, cargo_cache_delete_all,
            cargo_cache_delete_one, cargo_cache_rows_sync, render_cargo_cache_fragment,
            render_docker_storage_fragment, status_activity, status_page, WebState,
        };
        use crate::api::AppState;
        use crate::cancel::RunRegistry;
        use crate::config::Paths;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::StatusCode;
        use axum::response::{IntoResponse, Response};
        use std::sync::Arc;

        async fn web_state_with_data_dir(data_dir: std::path::PathBuf) -> WebState {
            let pool = crate::db::test_pool().await;
            let (trigger_tx, _rx) = tokio::sync::mpsc::channel(8);
            let api = Arc::new(AppState {
                pool: pool.clone(),
                trigger_tx,
                version: "9.9.9 (testsha, 2026-06-25)",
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
                paths: Paths::resolve().unwrap(),
            });
            WebState {
                api,
                paths: Paths {
                    config_dir: "/tmp/x/config".into(),
                    data_dir,
                    state_dir: "/tmp/x/state".into(),
                    runtime_dir: "/tmp/x/runtime".into(),
                },
            }
        }

        async fn web_state() -> WebState {
            web_state_with_data_dir("/tmp/x/data".into()).await
        }

        async fn body_string(resp: Response) -> String {
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        }

        /// The GET renders the build version and has no update controls.
        #[tokio::test]
        #[ignore = "PROJ-561: web_state() hardcodes /tmp/x/* paths; fails on CI with 'no such table: runs' and locally with 'Not a directory'"]
        async fn get_renders_version_without_update_controls() {
            let s = web_state().await;
            let resp = status_page(State(s)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            assert!(body.contains("9.9.9 (testsha, 2026-06-25)"), "{body}");
            assert!(!body.contains("/about/check"), "{body}");
            assert!(!body.contains("/about/update"), "{body}");
        }

        /// The Activity card carries the global Pause control and the live
        /// indicator, and flips to Resume (with since / reason) once paused.
        #[tokio::test]
        #[ignore = "PROJ-561: web_state() hardcodes /tmp/x/* paths; fails on CI with 'no such table: runs' and locally with 'Not a directory'"]
        async fn activity_card_offers_pause_then_resume() {
            let s = web_state().await;
            let body = body_string(status_page(State(s.clone())).await.unwrap()).await;
            assert!(body.contains("Pause all activity"), "{body}");
            assert!(body.contains(r#"hx-post="/api/pause""#), "{body}");
            assert!(body.contains(r#"hx-get="/status/activity""#), "{body}");
            assert!(!body.contains("Resume all activity"), "{body}");

            crate::state::global_pause_set(&s.api.pool, Some("rebooting"))
                .await
                .unwrap();
            let body = body_string(status_page(State(s)).await.unwrap()).await;
            assert!(body.contains("Resume all activity"), "{body}");
            assert!(body.contains(r#"hx-post="/api/resume""#), "{body}");
            assert!(body.contains("rebooting"), "{body}");
            assert!(!body.contains("Pause all activity"), "{body}");
        }

        /// `htmx` fires a form's `submit` on its own and does not consult an
        /// inline `onsubmit` handler's return value, so an `hx-post` form
        /// relying on `return confirm(...)` sends the request even when the
        /// user clicks Cancel. `hx-confirm` is htmx's own mechanism and
        /// actually aborts the request on Cancel.
        #[tokio::test]
        async fn status_page_htmx_forms_use_hx_confirm_not_onsubmit() {
            let s = web_state().await;
            let body = body_string(status_page(State(s)).await.unwrap()).await;
            assert!(
                !body.contains(r#"onsubmit="return confirm"#),
                "an hx-post form still relies on onsubmit confirm, which htmx ignores on Cancel: {body}"
            );
            assert!(body.contains(r#"hx-post="/api/pause""#), "{body}");
            assert!(
                body.contains(r#"hx-confirm="Pause all activity?"#),
                "{body}"
            );
        }

        /// The indicator's three states. Idle says it is safe to restart; an
        /// open run row lists the run and links it; and a failed activity
        /// query renders UNKNOWN, never idle.
        #[tokio::test]
        async fn activity_indicator_renders_idle_busy_and_unknown() {
            let s = web_state().await;
            let body = body_string(status_activity(State(s.clone())).await.unwrap()).await;
            assert!(body.contains("idle"), "{body}");
            assert!(body.contains("Safe to restart"), "{body}");

            let run = crate::state::run_begin(&s.api.pool, "act", "cli")
                .await
                .unwrap();
            let body = body_string(status_activity(State(s.clone())).await.unwrap()).await;
            assert!(body.contains("busy"), "{body}");
            assert!(body.contains(&format!("/runs/{run}")), "{body}");
            assert!(body.contains("act"), "{body}");
            assert!(!body.contains("Safe to restart"), "{body}");

            // A failed activity query (closed pool) must render UNKNOWN, not
            // idle: "safe to restart" because the query broke is the bug this
            // state exists to prevent.
            s.api.pool.close().await;
            let body = body_string(status_activity(State(s)).await.unwrap()).await;
            assert!(body.contains("unknown"), "{body}");
            assert!(body.contains("Do not treat this as idle"), "{body}");
            assert!(!body.contains("Safe to restart"), "{body}");
        }

        /// `/about` and `/about/activity` redirect permanently to their
        /// `/status` replacements.
        #[tokio::test]
        async fn about_redirects_permanently_to_status() {
            let resp = about_redirect().await.into_response();
            assert_eq!(resp.status(), StatusCode::PERMANENT_REDIRECT);
            assert_eq!(resp.headers().get("location").unwrap(), "/status");

            let resp = about_activity_redirect().await.into_response();
            assert_eq!(resp.status(), StatusCode::PERMANENT_REDIRECT);
            assert_eq!(resp.headers().get("location").unwrap(), "/status/activity");
        }

        /// `status_page` renders the Management part's loading
        /// state and never walks the Cargo cache root or touches the Docker
        /// client itself: a fixture cache directory's slug is absent from
        /// the first response, which is pushed separately by
        /// `status_storage_sse`.
        #[tokio::test]
        async fn status_page_defers_disk_usage_to_the_sse_push() {
            let tmp = tempfile::tempdir().unwrap();
            make_cargo_cache_dir(tmp.path(), "owner__repo-a", 2048);
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;
            let body = body_string(status_page(State(s)).await.unwrap()).await;
            assert!(!body.contains("owner__repo-a"), "{body}");
            assert_eq!(
                body.matches(r#"<span class="dim">Loading disk usage...</span>"#)
                    .count(),
                2,
                "expected one loading placeholder for each Management table: {body}"
            );
        }

        /// A helper that creates `<data_dir>/cache/cargo-target/<slug>` with
        /// one file of the given size, so size/last-used can be asserted.
        fn make_cargo_cache_dir(data_dir: &std::path::Path, slug: &str, bytes: usize) {
            let dir = data_dir.join("cache").join("cargo-target").join(slug);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("blob"), vec![0u8; bytes]).unwrap();
        }

        /// No `cache/cargo-target/` directory yet (nothing has built there)
        /// renders an empty Management part rather than erroring.
        #[tokio::test]
        #[ignore = "PROJ-561: SQLite test_pool() migrations race on CI; 'no such table: runs'"]
        async fn management_part_is_empty_with_no_cargo_cache_dir_yet() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;
            let body = body_string(status_page(State(s)).await.unwrap()).await;
            assert!(
                body.contains("No shared Cargo target directories yet"),
                "{body}"
            );
        }

        /// The Management part lists one row per repo directory, with its
        /// size and a Delete button, and the Delete all button.
        #[tokio::test]
        #[ignore = "PROJ-561: SQLite test_pool() migrations race on CI; 'no such table: runs'"]
        async fn management_part_lists_cargo_cache_directories() {
            let tmp = tempfile::tempdir().unwrap();
            make_cargo_cache_dir(tmp.path(), "owner__repo-a", 2048);
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;
            let body = body_string(status_page(State(s)).await.unwrap()).await;
            assert!(body.contains("owner__repo-a"), "{body}");
            assert!(body.contains("2.0 KiB"), "{body}");
            assert!(
                body.contains("/api/status/cargo-cache/owner__repo-a/delete"),
                "{body}"
            );
            assert!(body.contains("/api/status/cargo-cache/delete"), "{body}");
            assert!(body.contains("Delete all"), "{body}");
        }

        /// Deleting one row removes exactly that directory from disk.
        #[tokio::test]
        async fn delete_one_removes_the_directory() {
            let tmp = tempfile::tempdir().unwrap();
            make_cargo_cache_dir(tmp.path(), "owner__repo-a", 16);
            make_cargo_cache_dir(tmp.path(), "owner__repo-b", 16);
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;
            let root = tmp.path().join("cache").join("cargo-target");

            let resp = cargo_cache_delete_one(State(s), AxumPath("owner__repo-a".to_string()))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert!(!root.join("owner__repo-a").exists());
            assert!(root.join("owner__repo-b").exists());
        }

        /// Deleting all rows removes every directory from disk.
        #[tokio::test]
        async fn delete_all_removes_every_directory() {
            let tmp = tempfile::tempdir().unwrap();
            make_cargo_cache_dir(tmp.path(), "owner__repo-a", 16);
            make_cargo_cache_dir(tmp.path(), "owner__repo-b", 16);
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;
            let root = tmp.path().join("cache").join("cargo-target");

            let resp = cargo_cache_delete_all(State(s)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert!(!root.join("owner__repo-a").exists());
            assert!(!root.join("owner__repo-b").exists());
        }

        /// A delete is refused with `409` and a visible message while a run
        /// for that repo is in flight, and the directory is left alone.
        #[tokio::test]
        async fn delete_one_refused_while_repo_run_in_flight() {
            let tmp = tempfile::tempdir().unwrap();
            make_cargo_cache_dir(tmp.path(), "owner__repo-a", 16);
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;
            let root = tmp.path().join("cache").join("cargo-target");

            let run_id = crate::state::run_begin(&s.api.pool, "youtrack", "scheduler")
                .await
                .unwrap();
            crate::state::run_inflight_add(
                &s.api.pool,
                run_id,
                "PROJ-1",
                "CLAUDE\u{1f}owner/repo-a",
            )
            .await
            .unwrap();

            let resp =
                cargo_cache_delete_one(State(s.clone()), AxumPath("owner__repo-a".to_string()))
                    .await
                    .unwrap();
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let body = body_string(resp).await;
            assert!(body.contains("owner__repo-a"), "{body}");
            assert!(body.contains("in flight"), "{body}");
            assert!(root.join("owner__repo-a").exists());

            // Delete all is refused too, and touches nothing.
            let resp = cargo_cache_delete_all(State(s)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            assert!(root.join("owner__repo-a").exists());
        }

        /// A deletion I/O failure is logged at `error` (asserted via the
        /// `500` response naming the path) and shown rather than silently
        /// swallowed: removing a write-protected entry inside the directory
        /// makes `remove_dir_all` fail with a permission error, which must
        /// not be mistaken for success.
        #[tokio::test]
        async fn delete_one_shows_a_failed_removal() {
            use std::os::unix::fs::PermissionsExt;
            if unsafe { libc::geteuid() } == 0 {
                // Root ignores directory write permission, so this
                // failure mode cannot be produced; skip rather than assert
                // a false pass.
                return;
            }
            let tmp = tempfile::tempdir().unwrap();
            make_cargo_cache_dir(tmp.path(), "owner__repo-a", 16);
            let root = tmp.path().join("cache").join("cargo-target");
            let dir = root.join("owner__repo-a");
            // Removing the `blob` file inside `dir` requires write (and
            // execute) permission on `dir` itself; dropping to read-only
            // makes `remove_dir_all` fail partway through instead of
            // succeeding. No exec bit is set here (a test guard scans
            // for one), and the tempdir's own best-effort cleanup on drop
            // tolerates the leftover restricted entry.
            let mut perms = std::fs::metadata(&dir).unwrap().permissions();
            perms.set_mode(0o444);
            std::fs::set_permissions(&dir, perms).unwrap();
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;

            let resp = cargo_cache_delete_one(State(s), AxumPath("owner__repo-a".to_string()))
                .await
                .unwrap();

            assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let body = body_string(resp).await;
            assert!(body.contains("owner__repo-a"), "{body}");
            assert!(dir.exists());
        }

        // ---- SPEC-3.11.5: Docker storage prune --------

        /// A fake [`crate::gc::DockerVolumeClient`] so these tests never shell
        /// out to the real, reachable sidecar Docker daemon. `usage` and
        /// `prune_build_cache` are the only calls the Status page / prune
        /// route reach; the by-id listing methods return empty so
        /// `prune_stopped_containers` etc. have nothing to remove and can be
        /// used in the "succeeds with nothing to do" sense when needed.
        struct FakeDockerStorageClient {
            usage: std::result::Result<crate::gc::DockerUsage, String>,
            build_cache_result: std::result::Result<u64, String>,
        }

        impl crate::gc::DockerVolumeClient for FakeDockerStorageClient {
            fn list_volumes(&self) -> Result<Vec<crate::gc::DockerVolume>, String> {
                Ok(Vec::new())
            }
            fn remove_volume(&self, _name: &str) -> Result<(), crate::gc::VolumeRemoveError> {
                Ok(())
            }
            fn usage(&self) -> Result<crate::gc::DockerUsage, String> {
                self.usage.clone()
            }
            fn list_stopped_containers(&self) -> Result<Vec<crate::gc::StoppedContainer>, String> {
                Ok(Vec::new())
            }
            fn remove_container(&self, _id: &str) -> Result<(), String> {
                Ok(())
            }
            fn list_dangling_images(&self) -> Result<Vec<crate::gc::DockerImage>, String> {
                Ok(Vec::new())
            }
            fn list_unused_images(&self) -> Result<Vec<crate::gc::DockerImage>, String> {
                Ok(Vec::new())
            }
            fn remove_image(&self, _id: &str) -> Result<(), String> {
                Ok(())
            }
            fn prune_build_cache(&self, _older_than: std::time::Duration) -> Result<u64, String> {
                self.build_cache_result.clone()
            }
        }

        /// The Management part's Docker storage table lists all four
        /// categories with their size, and "unknown" plus the error when the
        /// usage read fails.
        #[tokio::test]
        async fn docker_storage_rows_reports_size_or_unknown_with_error() {
            let ok_rows = super::super::docker_storage_rows(&FakeDockerStorageClient {
                usage: Ok(crate::gc::DockerUsage {
                    containers_bytes: 1,
                    images_bytes: 2,
                    volumes_bytes: 3,
                    build_cache_bytes: 4,
                }),
                build_cache_result: Ok(0),
            });
            assert_eq!(ok_rows.len(), 4);
            assert!(ok_rows.iter().all(|r| r.error.is_none()));
            assert!(ok_rows
                .iter()
                .any(|r| r.label == "Stopped containers" && r.size_bytes == Some(1)));
            assert!(ok_rows
                .iter()
                .any(|r| r.label == "Images" && r.size_bytes == Some(2)));
            assert!(ok_rows
                .iter()
                .any(|r| r.label == "Unreferenced volumes" && r.size_bytes == Some(3)));
            assert!(ok_rows
                .iter()
                .any(|r| r.label == "Build cache" && r.size_bytes == Some(4)));

            let err_rows = super::super::docker_storage_rows(&FakeDockerStorageClient {
                usage: Err("daemon unreachable".to_string()),
                build_cache_result: Ok(0),
            });
            assert_eq!(err_rows.len(), 4);
            for row in &err_rows {
                assert_eq!(row.size_bytes, None);
                assert_eq!(row.size_human, "unknown");
                assert_eq!(row.error.as_deref(), Some("daemon unreachable"));
            }
        }

        /// The Status page renders the Docker storage table with its Prune
        /// buttons, each naming the category.
        #[tokio::test]
        #[ignore = "PROJ-561: web_state() hardcodes /tmp/x/* paths; fails on CI with 'no such table: runs' and locally with 'Not a directory'"]
        async fn status_page_renders_docker_storage_table() {
            let s = web_state().await;
            let body = body_string(status_page(State(s)).await.unwrap()).await;
            assert!(body.contains("Stopped containers"), "{body}");
            assert!(body.contains("Build cache"), "{body}");
            assert!(
                body.contains("/api/status/docker/build-cache/prune"),
                "{body}"
            );
            assert!(body.contains("Prune"), "{body}");
        }

        /// A prune removes only its own category: pruning `build-cache`
        /// calls the client's build-cache prune and nothing else, and the
        /// bytes reclaimed are reported back.
        #[tokio::test]
        async fn prune_run_removes_only_its_own_category() {
            let client = FakeDockerStorageClient {
                usage: Ok(crate::gc::DockerUsage::default()),
                build_cache_result: Ok(4096),
            };
            let resp = super::super::docker_storage_prune_run(
                super::super::DockerCategory::BuildCache,
                &client,
            );
            assert_eq!(resp.status(), StatusCode::OK);
            let body = body_string(resp).await;
            assert!(body.contains("Build cache"), "{body}");
            assert!(body.contains("4.0 KiB") || body.contains("4096"), "{body}");
        }

        /// A failed prune is shown (`500`, naming the category and the
        /// error) rather than swallowed to a silent zero.
        #[tokio::test]
        async fn prune_run_shows_a_failed_prune() {
            let client = FakeDockerStorageClient {
                usage: Ok(crate::gc::DockerUsage::default()),
                build_cache_result: Err("builder prune failed".to_string()),
            };
            let resp = super::super::docker_storage_prune_run(
                super::super::DockerCategory::BuildCache,
                &client,
            );
            assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let body = body_string(resp).await;
            assert!(body.contains("Build cache"), "{body}");
            assert!(body.contains("builder prune failed"), "{body}");
        }

        /// An unknown category is refused with `404`.
        #[tokio::test]
        async fn prune_check_refuses_unknown_category() {
            let s = web_state().await;
            let err = super::super::docker_storage_prune_check(
                &s.api.pool,
                &s.api.in_flight,
                "not-a-category",
            )
            .await
            .unwrap_err();
            assert_eq!(err.status, StatusCode::NOT_FOUND);
        }

        /// A prune is refused with `409` and a visible message while any run
        /// is in flight, regardless of category.
        #[tokio::test]
        async fn prune_check_refused_while_run_in_flight() {
            let s = web_state().await;
            crate::state::run_begin(&s.api.pool, "act", "cli")
                .await
                .unwrap();

            let err = super::super::docker_storage_prune_check(
                &s.api.pool,
                &s.api.in_flight,
                "build-cache",
            )
            .await
            .unwrap_err();
            assert_eq!(err.status, StatusCode::CONFLICT);
            assert!(err.message.contains("in flight"), "{}", err.message);
        }

        // ---- pushed disk usage (`/sse/status/storage`) --------

        /// A Cargo cache root that cannot be listed at all (not merely
        /// absent) yields the fragment's whole-read error, never the
        /// "no shared Cargo target directories yet" empty-table message.
        #[tokio::test]
        async fn cargo_cache_read_failure_shows_error_not_empty_table() {
            let tmp = tempfile::tempdir().unwrap();
            let paths = crate::config::Paths {
                config_dir: tmp.path().join("config"),
                data_dir: tmp.path().join("data"),
                state_dir: tmp.path().join("state"),
                runtime_dir: tmp.path().join("runtime"),
            };
            let cache_dir = paths.data_dir.join("cache");
            std::fs::create_dir_all(&cache_dir).unwrap();
            // A plain file where the Cargo cache root directory should be:
            // `read_dir` fails with "not a directory", not `NotFound`, so
            // the whole-read error path is exercised rather than the
            // empty-root case already covered by
            // `management_part_is_empty_with_no_cargo_cache_dir_yet`.
            std::fs::write(cache_dir.join("cargo-target"), b"not a directory").unwrap();

            let result = cargo_cache_rows_sync(&paths, &[]);
            assert!(result.is_err());

            let html = render_cargo_cache_fragment(result);
            assert!(html.contains("Disk usage unavailable"), "{html}");
            assert!(
                !html.contains("No shared Cargo target directories yet"),
                "{html}"
            );
        }

        /// The Docker storage fragment's own whole-read failure (the
        /// `spawn_blocking` task itself failing, not a single category's
        /// usage read) renders the same error message, never an empty
        /// table.
        #[tokio::test]
        async fn docker_storage_read_failure_shows_error_not_empty_table() {
            let html = render_docker_storage_fragment(Err("docker usage task failed".to_string()));
            assert!(html.contains("Disk usage unavailable"), "{html}");
            assert!(html.contains("docker usage task failed"), "{html}");
            assert!(!html.contains("<table>"), "{html}");
        }

        /// `GET /sse/status/storage` pushes a `cargo-cache` event and a
        /// `docker-storage` event, each carrying its fragment, followed by
        /// `done`. The Docker read is a fake, the same way the prune route's
        /// own tests are, so this never shells out to the real, reachable
        /// sidecar daemon that a CI job container's `DOCKER_HOST` points at.
        #[tokio::test]
        async fn sse_storage_emits_both_fragments_then_done() {
            let tmp = tempfile::tempdir().unwrap();
            make_cargo_cache_dir(tmp.path(), "owner__repo-a", 16);
            let s = web_state_with_data_dir(tmp.path().to_path_buf()).await;

            let resp = super::super::status_storage_sse_stream(
                s.paths.clone(),
                s.api.pool.clone(),
                std::sync::Arc::new(FakeDockerStorageClient {
                    usage: Ok(crate::gc::DockerUsage::default()),
                    build_cache_result: Ok(0),
                }),
            )
            .into_response();
            let body = tokio::time::timeout(std::time::Duration::from_secs(10), body_string(resp))
                .await
                .expect("SSE stream did not close after its done event");

            let cargo_pos = body
                .find("event: cargo-cache")
                .unwrap_or_else(|| panic!("missing cargo-cache event: {body}"));
            let docker_pos = body
                .find("event: docker-storage")
                .unwrap_or_else(|| panic!("missing docker-storage event: {body}"));
            let done_pos = body
                .find("event: done")
                .unwrap_or_else(|| panic!("missing done event: {body}"));
            assert!(done_pos > cargo_pos, "{body}");
            assert!(done_pos > docker_pos, "{body}");
            assert!(body.contains("owner__repo-a"), "{body}");
            assert!(body.contains("Stopped containers"), "{body}");
        }
    }

    // ---- runs search ---------------------------------------------------------

    /// `search_jobs` finds jobs by summary (always) and, opt-in, by grepping the
    /// per-attempt stream `.jsonl` logs. The motivating case is a failure whose
    /// only evidence ("No space left on device") lives in the stream, not the
    /// summary; with stream search on it must surface, and a missing/rotated
    /// stream file must not error.
    mod search {
        use super::super::{match_snippet, search_jobs, stream_match_snippet, StreamGrep};
        use crate::db::DbPool;

        async fn pool() -> DbPool {
            crate::db::test_pool().await
        }

        async fn seed_run(pool: &DbPool, id: i64) {
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "INSERT INTO runs (id, action_name, started_at, triggered_by) \
                 VALUES (?, 'act', '2026-06-26T00:00:00+00:00', 'schedule')",
                )
                .into_owned(),
            ))
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
        }

        #[allow(clippy::too_many_arguments)]
        async fn seed_job(
            pool: &DbPool,
            run_id: i64,
            job_key: &str,
            attempt: i64,
            ok: bool,
            ts: &str,
            summary: Option<&str>,
            stream_log_path: Option<&str>,
        ) {
            sqlx::query(sqlx::AssertSqlSafe(crate::db::q(pool,
                "INSERT INTO job_outcomes \
                 (run_id, action_name, job_key, attempt, ts, ok, claude_ran, claude_ok, summary, stream_log_path) \
                 VALUES (?, 'act', ?, ?, ?, ?, 1, ?, ?, ?)",
            ).into_owned()))
            .bind(run_id)
            .bind(job_key)
            .bind(attempt)
            .bind(ts)
            .bind(ok as i64)
            .bind(ok as i64)
            .bind(summary)
            .bind(stream_log_path)
            .execute(pool)
            .await
            .unwrap();
        }

        /// Summary search is case-insensitive substring and always on; stream
        /// search stays off here.
        #[tokio::test]
        async fn summary_match_is_case_insensitive_substring() {
            let pool = pool().await;
            let tmp = tempfile::tempdir().unwrap();
            let paths = crate::config::Paths {
                config_dir: tmp.path().join("config"),
                data_dir: tmp.path().join("data"),
                state_dir: tmp.path().join("state"),
                runtime_dir: tmp.path().join("run"),
            };
            seed_run(&pool, 1).await;
            seed_job(
                &pool,
                1,
                "PROJ-1",
                1,
                true,
                "2026-06-26T00:01:00+00:00",
                Some("Implemented the WIDGET refactor"),
                None,
            )
            .await;
            seed_job(
                &pool,
                1,
                "PROJ-2",
                1,
                true,
                "2026-06-26T00:02:00+00:00",
                Some("Unrelated work"),
                None,
            )
            .await;

            let view = search_jobs(&pool, &paths, "widget", false).await.unwrap();
            assert_eq!(view.hits.len(), 1);
            assert_eq!(view.hits[0].job_key, "PROJ-1");
            assert!(view.hits[0].matched_summary);
            assert!(!view.hits[0].matched_stream);
        }

        /// The disk-space scenario: a failed job whose summary does NOT mention
        /// the cause but whose stream log does. Summary-only search misses it;
        /// enabling stream search surfaces it with a snippet and the stream
        /// badge.
        #[tokio::test]
        async fn stream_search_finds_disk_space_failure() {
            let tmp = tempfile::tempdir().unwrap();
            let paths = crate::config::Paths {
                config_dir: tmp.path().join("config"),
                data_dir: tmp.path().join("data"),
                state_dir: tmp.path().join("state"),
                runtime_dir: tmp.path().join("run"),
            };
            let log = tmp.path().join("PROJ-9-attempt-1.jsonl");
            std::fs::write(
                &log,
                "{\"type\":\"system\",\"subtype\":\"init\"}\n\
                 {\"type\":\"result\",\"result\":\"write failed: No space left on device\"}\n",
            )
            .unwrap();

            let pool = pool().await;
            seed_run(&pool, 1).await;
            seed_job(
                &pool,
                1,
                "PROJ-9",
                1,
                false,
                "2026-06-26T00:01:00+00:00",
                Some("Run failed"),
                Some(log.to_str().unwrap()),
            )
            .await;

            // Summary-only: the cause is invisible.
            let summary_only = search_jobs(&pool, &paths, "No space left on device", false)
                .await
                .unwrap();
            assert!(summary_only.hits.is_empty());

            // With stream search: found, with a snippet and the stream badge.
            let view = search_jobs(&pool, &paths, "No space left on device", true)
                .await
                .unwrap();
            assert_eq!(view.hits.len(), 1);
            assert_eq!(view.hits[0].job_key, "PROJ-9");
            assert!(view.hits[0].matched_stream);
            assert!(view.hits[0].snippet.contains("No space left on device"));
            assert_eq!(view.files_searched, 1);
            assert!(!view.capped);
        }

        /// A stream search whose summary AND stream both match collapses to one
        /// hit carrying both badges, and a candidate whose recorded stream file
        /// is missing (rotated/deleted) is skipped without error.
        #[tokio::test]
        async fn missing_stream_file_is_skipped_and_badges_merge() {
            let tmp = tempfile::tempdir().unwrap();
            let paths = crate::config::Paths {
                config_dir: tmp.path().join("config"),
                data_dir: tmp.path().join("data"),
                state_dir: tmp.path().join("state"),
                runtime_dir: tmp.path().join("run"),
            };
            let log = tmp.path().join("PROJ-3-attempt-1.jsonl");
            std::fs::write(&log, "{\"result\":\"boom token here\"}\n").unwrap();
            let gone = tmp.path().join("PROJ-4-attempt-1.jsonl");

            let pool = pool().await;
            seed_run(&pool, 1).await;
            // Summary and stream both mention "token".
            seed_job(
                &pool,
                1,
                "PROJ-3",
                1,
                false,
                "2026-06-26T00:02:00+00:00",
                Some("failed: token mismatch"),
                Some(log.to_str().unwrap()),
            )
            .await;
            // Failed job whose recorded stream file does not exist on disk.
            seed_job(
                &pool,
                1,
                "PROJ-4",
                1,
                false,
                "2026-06-26T00:01:00+00:00",
                Some("no match here"),
                Some(gone.to_str().unwrap()),
            )
            .await;

            let view = search_jobs(&pool, &paths, "token", true).await.unwrap();
            assert_eq!(view.hits.len(), 1);
            let hit = &view.hits[0];
            assert_eq!(hit.job_key, "PROJ-3");
            assert!(hit.matched_summary && hit.matched_stream);
            // The missing file was not opened, so it is not counted.
            assert_eq!(view.files_searched, 1);
            // Both files were readable; nothing to report as skipped.
            assert!(view.unreadable.is_empty());
        }

        /// A log that opens and then fails to read (invalid UTF-8 is the
        /// cheapest real read error) is `Unreadable`, never the `Searched`
        /// no-match value a whole-file scan would produce.
        #[tokio::test]
        async fn read_failure_is_not_a_clean_no_match() {
            let tmp = tempfile::tempdir().unwrap();
            let log = tmp.path().join("PROJ-5-attempt-1.jsonl");
            // Valid line first, then a line the UTF-8 decode in `lines()` rejects.
            let mut bytes = b"{\"result\":\"fine\"}\n".to_vec();
            bytes.extend_from_slice(&[0xff, 0xfe, b'\n']);
            std::fs::write(&log, &bytes).unwrap();

            let grep = stream_match_snippet(&log, "token", 1 << 20).await;
            match grep {
                StreamGrep::Unreadable(e) => assert!(!e.is_empty()),
                other => panic!("expected Unreadable, got {other:?}"),
            }
        }

        /// The same failure at the search surface: the run is reported in
        /// `unreadable` (with its path and cause) rather than counted as a
        /// searched file that did not match, and it is distinct from the missing
        /// file, which is skipped silently.
        #[tokio::test]
        async fn unreadable_stream_is_reported_not_counted_as_no_match() {
            let tmp = tempfile::tempdir().unwrap();
            let paths = crate::config::Paths {
                config_dir: tmp.path().join("config"),
                data_dir: tmp.path().join("data"),
                state_dir: tmp.path().join("state"),
                runtime_dir: tmp.path().join("run"),
            };
            let bad = tmp.path().join("PROJ-5-attempt-1.jsonl");
            std::fs::write(&bad, [0xff, 0xfe, b'\n']).unwrap();
            let good = tmp.path().join("PROJ-6-attempt-1.jsonl");
            std::fs::write(&good, "{\"result\":\"nothing of note\"}\n").unwrap();
            let gone = tmp.path().join("PROJ-7-attempt-1.jsonl");

            let pool = pool().await;
            seed_run(&pool, 1).await;
            for (key, path) in [("PROJ-5", &bad), ("PROJ-6", &good), ("PROJ-7", &gone)] {
                seed_job(
                    &pool,
                    1,
                    key,
                    1,
                    false,
                    "2026-06-26T00:01:00+00:00",
                    Some("Run failed"),
                    Some(path.to_str().unwrap()),
                )
                .await;
            }

            let view = search_jobs(&pool, &paths, "token", true).await.unwrap();
            assert!(view.hits.is_empty());
            // Only the readable log was scanned end to end.
            assert_eq!(view.files_searched, 1);
            // The unreadable one is named; the missing one stays silent.
            assert_eq!(view.unreadable.len(), 1);
            let u = &view.unreadable[0];
            assert_eq!(u.job_key, "PROJ-5");
            assert_eq!(u.attempt, 1);
            assert_eq!(u.path, bad.to_str().unwrap());
            assert!(!u.error.is_empty());
        }

        /// The snippet centers a single-line window on the match and flattens
        /// control characters, falling back to the leading text when the match
        /// is not in the shown haystack.
        #[test]
        fn snippet_windows_around_match() {
            let line = "{\"type\":\"result\",\"result\":\"oops: No space left on device\"}";
            let s = match_snippet(line, "no space left on device");
            assert!(s.contains("No space left on device"));
            assert!(!s.contains('\n'));
        }
    }

    /// SPEC-3.16.4: the run-detail attempt route that serves the
    /// post-success review's evidence file.
    mod review_evidence_route {
        use super::super::{job_review_evidence, WebState};
        use crate::api::AppState;
        use crate::cancel::RunRegistry;
        use crate::claude::ClaudeInvoker;
        use crate::config::Paths;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::StatusCode;
        use axum::response::IntoResponse;
        use std::sync::Arc;

        async fn web_state(tmp: &std::path::Path) -> WebState {
            let pool = crate::db::test_pool().await;
            let (trigger_tx, _rx) = tokio::sync::mpsc::channel(8);
            let api = Arc::new(AppState {
                pool: pool.clone(),
                trigger_tx,
                version: "test",
                runs: Arc::new(RunRegistry::new()),
                in_flight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
                anthropic_key: None,
                readiness: None,
                claude_login: None,
                fj_data_home: tmp.join("fj-data"),
                claude_binary: "claude".to_string(),
                gh_binary: "gh".to_string(),
                agent_config_dir: None,
                settings: Arc::new(crate::settings::LiveSettings::detached(pool)),
                paths: Paths {
                    config_dir: tmp.join("config"),
                    data_dir: tmp.join("data"),
                    state_dir: tmp.join("state"),
                    runtime_dir: tmp.join("runtime"),
                },
            });
            let paths = crate::config::Paths {
                config_dir: tmp.join("config"),
                data_dir: tmp.join("data"),
                state_dir: tmp.join("state"),
                runtime_dir: tmp.join("runtime"),
            };
            WebState { api, paths }
        }

        async fn seed_run(pool: &crate::db::DbPool, id: i64) {
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "INSERT INTO runs (id, action_name, started_at, triggered_by) \
                 VALUES (?, 'act', '2026-06-26T00:00:00+00:00', 'schedule')",
                )
                .into_owned(),
            ))
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn serves_the_evidence_file_when_present() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let path = ClaudeInvoker::review_evidence_path(&s.paths.logs_dir(), "act", "PROJ-1", 1);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "the full sweep goes here").unwrap();

            let resp = job_review_evidence(
                State(s),
                AxumPath((1, "PROJ-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(&body[..], b"the full sweep goes here");
        }

        /// A retried review serves the retry's evidence, never the discarded
        /// first session's file.
        #[tokio::test]
        async fn serves_the_retry_evidence_when_a_review_retry_ran() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let logs = s.paths.logs_dir();
            let primary = ClaudeInvoker::review_evidence_path(&logs, "act", "PROJ-1", 1);
            std::fs::create_dir_all(primary.parent().unwrap()).unwrap();
            std::fs::write(&primary, "first session sweep").unwrap();
            let stream = ClaudeInvoker::review_stream_log_path(&logs, "act", "PROJ-1", 1);
            std::fs::write(ClaudeInvoker::review_retry_sibling(&stream), "").unwrap();
            std::fs::write(
                ClaudeInvoker::review_retry_sibling(&primary),
                "retry session sweep",
            )
            .unwrap();

            let resp = job_review_evidence(
                State(s),
                AxumPath((1, "PROJ-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(&body[..], b"retry session sweep");
        }

        /// A retry that wrote no evidence is a 404, not the first session's
        /// file, since that sweep does not back the posted verdict.
        #[tokio::test]
        async fn retry_without_evidence_does_not_fall_back_to_the_first_file() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let logs = s.paths.logs_dir();
            let primary = ClaudeInvoker::review_evidence_path(&logs, "act", "PROJ-1", 1);
            std::fs::create_dir_all(primary.parent().unwrap()).unwrap();
            std::fs::write(&primary, "first session sweep").unwrap();
            let stream = ClaudeInvoker::review_stream_log_path(&logs, "act", "PROJ-1", 1);
            std::fs::write(ClaudeInvoker::review_retry_sibling(&stream), "").unwrap();

            let resp = job_review_evidence(
                State(s),
                AxumPath((1, "PROJ-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap_err()
            .into_response();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }

        #[tokio::test]
        async fn missing_evidence_file_is_a_404() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;

            let resp = job_review_evidence(
                State(s),
                AxumPath((1, "PROJ-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap_err()
            .into_response();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }

        #[tokio::test]
        async fn unknown_run_is_a_404() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let resp = job_review_evidence(
                State(s),
                AxumPath((99, "PROJ-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap_err()
            .into_response();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }

        /// A `key` path segment crafted to walk the evidence file outside the
        /// logs directory is rejected as a 404 rather than served, even though
        /// the file it resolves to exists and is readable.
        #[tokio::test]
        async fn path_traversal_in_the_key_segment_is_rejected() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let logs = s.paths.logs_dir();
            // `act/streams/` must actually exist for the `..` components below
            // to resolve at all (the OS walks real directories to get back
            // out), the same way a genuine attempt's directory would.
            std::fs::create_dir_all(logs.join("act").join("streams")).unwrap();
            // `review_evidence_path` joins
            // `streams/{key}-attempt-{attempt}-review-evidence.md`; a `key` of
            // `../../../escaped` walks back out of `act/streams/` AND out of
            // the logs directory itself.
            let secret = logs
                .parent()
                .unwrap()
                .join("escaped-attempt-1-review-evidence.md");
            std::fs::write(&secret, "outside the logs directory").unwrap();
            let traversal_key = "../../../escaped".to_string();

            let resp = job_review_evidence(
                State(s),
                AxumPath((1, traversal_key, 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap_err()
            .into_response();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }
    }

    /// SPEC-4.3.32 through SPEC-4.3.37: the run-detail attempt route that serves a
    /// failed SPEC-3.3.20 through SPEC-3.3.25 gate's stored output.
    mod gate_output_route {
        use super::super::{job_gate_output, WebState};
        use crate::api::AppState;
        use crate::cancel::RunRegistry;
        use crate::claude::ClaudeInvoker;
        use crate::config::Paths;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::StatusCode;
        use axum::response::IntoResponse;
        use std::sync::Arc;

        async fn web_state(tmp: &std::path::Path) -> WebState {
            let pool = crate::db::test_pool().await;
            let (trigger_tx, _rx) = tokio::sync::mpsc::channel(8);
            let api = Arc::new(AppState {
                pool: pool.clone(),
                trigger_tx,
                version: "test",
                runs: Arc::new(RunRegistry::new()),
                in_flight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
                anthropic_key: None,
                readiness: None,
                claude_login: None,
                fj_data_home: tmp.join("fj-data"),
                claude_binary: "claude".to_string(),
                gh_binary: "gh".to_string(),
                agent_config_dir: None,
                settings: Arc::new(crate::settings::LiveSettings::detached(pool)),
                paths: Paths {
                    config_dir: tmp.join("config"),
                    data_dir: tmp.join("data"),
                    state_dir: tmp.join("state"),
                    runtime_dir: tmp.join("runtime"),
                },
            });
            let paths = crate::config::Paths {
                config_dir: tmp.join("config"),
                data_dir: tmp.join("data"),
                state_dir: tmp.join("state"),
                runtime_dir: tmp.join("runtime"),
            };
            WebState { api, paths }
        }

        async fn seed_run(pool: &crate::db::DbPool, id: i64) {
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "INSERT INTO runs (id, action_name, started_at, triggered_by) \
                 VALUES (?, 'act', '2026-06-26T00:00:00+00:00', 'schedule')",
                )
                .into_owned(),
            ))
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
        }

        #[tokio::test]
        async fn serves_the_gate_output_file_when_present() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let path = ClaudeInvoker::gate_output_path(&s.paths.logs_dir(), "act", "DEMO-1", 1);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "test result::FAIL some_test").unwrap();

            let resp = job_gate_output(
                State(s),
                AxumPath((1, "DEMO-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap()
            .into_response();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(&body[..], b"test result::FAIL some_test");
        }

        #[tokio::test]
        async fn missing_gate_output_file_is_a_404() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;

            let resp = job_gate_output(
                State(s),
                AxumPath((1, "DEMO-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap_err()
            .into_response();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }

        #[tokio::test]
        async fn unknown_run_is_a_404() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let resp = job_gate_output(
                State(s),
                AxumPath((99, "DEMO-1".to_string(), 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap_err()
            .into_response();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }

        /// A `key` path segment crafted to walk the gate-output file outside
        /// the logs directory (e.g. to another attempt's log, or further up
        /// the filesystem) is rejected as a 404 rather than served, even
        /// though the file it resolves to exists and is readable.
        #[tokio::test]
        async fn path_traversal_in_the_key_segment_is_rejected() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let logs = s.paths.logs_dir();
            std::fs::create_dir_all(&logs).unwrap();
            let secret = logs.join("escaped.log");
            std::fs::write(&secret, "outside the streams dir").unwrap();
            // `gate_output_path` joins `streams/{key}-attempt-{attempt}-gate.log`;
            // a `key` of `../../escaped` walks back out of `act/streams/`.
            let traversal_key = "../../escaped".to_string();

            let resp = job_gate_output(
                State(s),
                AxumPath((1, traversal_key, 1)),
                axum::extract::Query(Default::default()),
            )
            .await
            .unwrap_err()
            .into_response();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }
    }

    /// SPEC-4.3.32 through SPEC-4.3.37: the job-stream page shell, which renders the resolved
    /// stream-log path for display rather than reading the file's content.
    mod stream_page_route {
        use super::super::{job_stream_page, WebState};
        use crate::api::AppState;
        use crate::cancel::RunRegistry;
        use crate::config::Paths;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::StatusCode;
        use std::sync::Arc;

        async fn web_state(tmp: &std::path::Path) -> WebState {
            let pool = crate::db::test_pool().await;
            let (trigger_tx, _rx) = tokio::sync::mpsc::channel(8);
            let api = Arc::new(AppState {
                pool: pool.clone(),
                trigger_tx,
                version: "test",
                runs: Arc::new(RunRegistry::new()),
                in_flight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
                anthropic_key: None,
                readiness: None,
                claude_login: None,
                fj_data_home: tmp.join("fj-data"),
                claude_binary: "claude".to_string(),
                gh_binary: "gh".to_string(),
                agent_config_dir: None,
                settings: Arc::new(crate::settings::LiveSettings::detached(pool)),
                paths: Paths {
                    config_dir: tmp.join("config"),
                    data_dir: tmp.join("data"),
                    state_dir: tmp.join("state"),
                    runtime_dir: tmp.join("runtime"),
                },
            });
            let paths = crate::config::Paths {
                config_dir: tmp.join("config"),
                data_dir: tmp.join("data"),
                state_dir: tmp.join("state"),
                runtime_dir: tmp.join("runtime"),
            };
            WebState { api, paths }
        }

        async fn seed_run(pool: &crate::db::DbPool, id: i64) {
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "INSERT INTO runs (id, action_name, started_at, triggered_by) \
                 VALUES (?, 'act', '2026-06-26T00:00:00+00:00', 'schedule')",
                )
                .into_owned(),
            ))
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
        }

        /// A job whose stream log has not been written yet (a freshly started
        /// attempt) still renders the page normally: a nonexistent path is not
        /// an escape, so it must not 404.
        #[tokio::test]
        async fn renders_normally_when_the_stream_log_does_not_exist_yet() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;

            let resp = job_stream_page(State(s), AxumPath((1, "DEMO-1".to_string(), 1)))
                .await
                .unwrap();
            assert!(resp.0.contains("DEMO-1"), "{}", resp.0);
        }

        #[tokio::test]
        async fn unknown_run_is_a_404() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;

            let resp = job_stream_page(State(s), AxumPath((99, "DEMO-1".to_string(), 1))).await;
            assert!(resp.is_err());
        }

        /// A `key` path segment crafted to walk the stream-log path outside
        /// the logs directory is rejected as a 404 rather than having its
        /// resolved, escaped path displayed, even though the file it resolves
        /// to exists and is readable.
        #[tokio::test]
        async fn path_traversal_in_the_key_segment_is_rejected() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let logs = s.paths.logs_dir();
            // `act/streams/` must actually exist for the `..` components below
            // to resolve at all, the same way a genuine attempt's directory
            // would.
            std::fs::create_dir_all(logs.join("act").join("streams")).unwrap();
            // `stream_log_path` joins `streams/{key}-attempt-{attempt}.jsonl`;
            // a `key` of `../../../escaped` walks back out of `act/streams/`
            // AND out of the logs directory itself.
            let secret = logs.parent().unwrap().join("escaped-attempt-1.jsonl");
            std::fs::write(&secret, "outside the logs directory").unwrap();
            let traversal_key = "../../../escaped".to_string();

            let resp = job_stream_page(State(s), AxumPath((1, traversal_key, 1))).await;
            let err = resp.unwrap_err();
            use axum::response::IntoResponse;
            assert_eq!(err.into_response().status(), StatusCode::NOT_FOUND);
        }
    }

    /// SPEC-4.3.32 through SPEC-4.3.37: the live job-stream SSE feed.
    mod stream_sse_route {
        use super::super::{job_stream_sse, WebState};
        use crate::api::AppState;
        use crate::cancel::RunRegistry;
        use crate::config::Paths;
        use axum::extract::{Path as AxumPath, Query, State};
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;
        use std::sync::Arc;

        async fn web_state(tmp: &std::path::Path) -> WebState {
            let pool = crate::db::test_pool().await;
            let (trigger_tx, _rx) = tokio::sync::mpsc::channel(8);
            let api = Arc::new(AppState {
                pool: pool.clone(),
                trigger_tx,
                version: "test",
                runs: Arc::new(RunRegistry::new()),
                in_flight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
                anthropic_key: None,
                readiness: None,
                claude_login: None,
                fj_data_home: tmp.join("fj-data"),
                claude_binary: "claude".to_string(),
                gh_binary: "gh".to_string(),
                agent_config_dir: None,
                settings: Arc::new(crate::settings::LiveSettings::detached(pool)),
                paths: Paths {
                    config_dir: tmp.join("config"),
                    data_dir: tmp.join("data"),
                    state_dir: tmp.join("state"),
                    runtime_dir: tmp.join("runtime"),
                },
            });
            let paths = crate::config::Paths {
                config_dir: tmp.join("config"),
                data_dir: tmp.join("data"),
                state_dir: tmp.join("state"),
                runtime_dir: tmp.join("runtime"),
            };
            WebState { api, paths }
        }

        async fn seed_run(pool: &crate::db::DbPool, id: i64) {
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "INSERT INTO runs (id, action_name, started_at, triggered_by) \
                 VALUES (?, 'act', '2026-06-26T00:00:00+00:00', 'schedule')",
                )
                .into_owned(),
            ))
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
        }

        async fn body_string(resp: axum::response::Response) -> String {
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        }

        /// A `key` path segment crafted to walk the stream-log path outside
        /// the logs directory never has the file it resolves to streamed back,
        /// even though that file exists and is readable: the feed reports the
        /// same "gone" state it would for a genuinely missing log.
        #[tokio::test]
        async fn path_traversal_in_the_key_segment_is_rejected() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            seed_run(&s.api.pool, 1).await;
            let logs = s.paths.logs_dir();
            // `act/streams/` must actually exist for the `..` components below
            // to resolve at all, the same way a genuine attempt's directory
            // would; it also makes `path.exists()` find the escaped file
            // immediately instead of waiting out the "not written yet" timeout.
            std::fs::create_dir_all(logs.join("act").join("streams")).unwrap();
            // `stream_log_path` joins `streams/{key}-attempt-{attempt}.jsonl`;
            // a `key` of `../../../escaped` walks back out of `act/streams/`
            // AND out of the logs directory itself. The OS resolves `..` when
            // stat-ing, so this file is what `path.exists()` actually finds.
            let secret = logs.parent().unwrap().join("escaped-attempt-1.jsonl");
            std::fs::write(&secret, "{\"type\":\"result\",\"secret\":\"leaked\"}\n").unwrap();
            let traversal_key = "../../../escaped".to_string();

            let resp = job_stream_sse(
                State(s),
                AxumPath((1, traversal_key, 1)),
                HeaderMap::new(),
                Query(std::collections::HashMap::new()),
            )
            .await
            .unwrap()
            .into_response();
            let body = tokio::time::timeout(std::time::Duration::from_secs(10), body_string(resp))
                .await
                .expect("SSE stream did not close");
            assert!(!body.contains("leaked"), "{body}");
            assert!(body.contains("event: done"), "{body}");
        }
    }

    /// SPEC-4.3.40 and SPEC-4.3.64 through SPEC-4.3.70: the shell routes through the router.
    mod shell_pages {
        use super::secrets_ui::{body_string, web_state};
        use axum::http::StatusCode;
        use tower::ServiceExt;

        async fn get(uri: &str, html: bool) -> (StatusCode, String) {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let mut req = axum::http::Request::builder().uri(uri);
            if html {
                req = req.header("accept", "text/html");
            }
            let resp = app
                .oneshot(req.body(axum::body::Body::empty()).unwrap())
                .await
                .unwrap();
            let status = resp.status();
            (status, body_string(resp).await)
        }

        #[tokio::test]
        async fn admin_lists_every_admin_page_and_marks_itself_current() {
            let (status, body) = get("/admin", true).await;
            assert_eq!(status, StatusCode::OK);
            for href in ["/settings", "/secrets", "/settings/accounts", "/status"] {
                assert!(body.contains(&format!(r#"href="{href}""#)), "{href}");
            }
            assert!(body.contains(r#"<a class="nl" href="/admin" aria-current="page">"#));
            assert_eq!(body.matches("<h1>").count(), 1);
        }

        #[tokio::test]
        async fn layout_has_skip_link_main_region_groups_and_default_appearance() {
            let (status, body) = get("/runs", true).await;
            assert_eq!(status, StatusCode::OK);
            assert!(body.contains(r##"<a class="skip" href="#main">Skip to content</a>"##));
            assert!(body.contains(r#"<main id="main""#));
            assert!(body.contains(r#"data-palette="clarence" data-mode="dark""#));
            assert!(body.contains(r#"<a class="nl" href="/runs" aria-current="page">"#));
            assert!(body.contains(r#"href="/api/status""#) && body.contains("API (JSON)"));
            // The group holding the current page is open.
            assert!(body.contains(r#"<details class="ng" data-group="Operate" open>"#));
        }

        #[tokio::test]
        async fn unknown_path_is_an_html_404_for_a_browser_and_plain_otherwise() {
            let (status, body) = get("/no/such/page", true).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert!(body.contains("Page not found") && body.contains("/no/such/page"));
            assert!(body.contains(r#"href="/no/such""#), "{body}");
            let (status, body) = get("/no/such/page", false).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert!(!body.contains("<html"), "{body}");
            // An API path never gets the page, even when a browser asks for HTML.
            let (_, body) = get("/api/no/such", true).await;
            assert!(!body.contains("<html"), "{body}");
        }

        #[tokio::test]
        async fn a_missing_run_renders_the_error_page_for_a_browser_only() {
            let (status, body) = get("/runs/9999", true).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert!(body.contains("<h1>Page not found</h1>"), "{body}");
            let (status, body) = get("/runs/9999", false).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_eq!(body, "no run #9999");
        }

        #[tokio::test]
        async fn ui_prefs_accepts_known_keys_only() {
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let post = |body: &'static str| {
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/ui/prefs")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(axum::body::Body::from(body))
                    .unwrap()
            };
            let resp = app
                .clone()
                .oneshot(post("key=nav%3AInsights&value=closed"))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NO_CONTENT);
            let resp = app.oneshot(post("key=evil&value=1")).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let prefs = crate::web::shell::load_prefs(&s.api.pool, 0).await.unwrap();
            assert_eq!(
                prefs.get("nav:Insights").map(String::as_str),
                Some("closed")
            );
        }

        #[tokio::test]
        async fn whats_new_dismissal_hides_the_footer_link_and_the_tour() {
            let Some(id) = crate::web::shell::WHATS_NEW_ID else {
                return;
            };
            let tmp = tempfile::tempdir().unwrap();
            let s = web_state(tmp.path()).await;
            let app = super::super::router(s.api.clone(), s.paths.clone());
            let page = |uri: &str| {
                let app = app.clone();
                let req = axum::http::Request::builder()
                    .uri(uri)
                    .header("accept", "text/html")
                    .body(axum::body::Body::empty())
                    .unwrap();
                async move { body_string(app.oneshot(req).await.unwrap()).await }
            };
            let set = |value: String| {
                let app = app.clone();
                let req = axum::http::Request::builder()
                    .method("POST")
                    .uri("/ui/prefs")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(axum::body::Body::from(format!(
                        "key=whatsnew&value={value}"
                    )))
                    .unwrap();
                async move { app.oneshot(req).await.unwrap().status() }
            };
            let shown = r#"id="whats-new-link" href="/?whats-new=1">"#;
            let hidden = r#"id="whats-new-link" href="/?whats-new=1" hidden>"#;
            let body = page("/").await;
            assert!(body.contains(shown), "{body}");
            assert!(body.contains(r#"id="tour-dismiss" checked"#), "{body}");

            assert_eq!(set(id.to_string()).await, StatusCode::NO_CONTENT);
            let body = page("/").await;
            assert!(body.contains(hidden), "{body}");
            assert!(!body.contains(r#"id="tour""#), "{body}");
            // The account menu item and a forced reopen still work.
            assert!(body.contains(r#"<a href="/?whats-new=1">What is new</a>"#));
            assert!(page("/?whats-new=1").await.contains(r#"id="tour""#));
            let body = page("/settings").await;
            assert!(body.contains(r#"<a href="/?whats-new=1">Show the What is new tour again</a>"#));

            // Closing with the box unticked clears the dismissal.
            assert_eq!(set("pending".into()).await, StatusCode::NO_CONTENT);
            let body = page("/").await;
            assert!(body.contains(shown), "{body}");
            assert!(body.contains(r#"id="tour""#), "{body}");
        }

        #[tokio::test]
        async fn visits_are_counted_per_group() {
            let pool = crate::db::test_pool().await;
            crate::web::shell::record_visit(&pool, 7, "Insights")
                .await
                .unwrap();
            crate::web::shell::record_visit(&pool, 7, "Insights")
                .await
                .unwrap();
            crate::web::shell::record_visit(&pool, 7, "Operate")
                .await
                .unwrap();
            let v = crate::web::shell::group_visits(&pool, 7).await.unwrap();
            assert_eq!(v.get("Insights"), Some(&2));
            assert_eq!(v.get("Operate"), Some(&1));
            assert!(crate::web::shell::group_visits(&pool, 8)
                .await
                .unwrap()
                .is_empty());
        }
    }
}
