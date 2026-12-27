//! SPEC-4.3.64 through SPEC-4.3.80: the shared page shell.
//!
//! A middleware builds one [`Shell`] per request (appearance cookie, account,
//! navigation state, activity status) and holds it in a task-local, so every
//! template reads it through [`ctx`] without each page struct carrying it.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Form, Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use crate::db::DbPool;

/// SPEC-4.3.76: the first-party appearance cookie: `palette.mode.inflight-view`.
pub const APPEARANCE_COOKIE: &str = "claude_run_ui";

/// SPEC-4.3.73: the "what is new" entry this release declares, `None` for none.
pub const WHATS_NEW_ID: Option<&str> = Some("web-ui-shell");

/// Marker the auth gate attaches so the shell knows `/logout` exists.
#[derive(Clone, Copy)]
pub struct GatePresent;

/// SPEC-4.3.76: palette, color mode and the in-flight view (SPEC-4.3.79).
#[derive(Debug, Clone, PartialEq)]
pub struct Appearance {
    pub palette: String,
    pub mode: &'static str,
    pub compact: bool,
}

impl Default for Appearance {
    fn default() -> Self {
        Self {
            palette: super::palette::DEFAULT_PALETTE.to_string(),
            mode: "dark",
            compact: false,
        }
    }
}

impl Appearance {
    /// Parse the cookie value; any unknown part falls back to its default.
    pub fn parse(raw: &str) -> Self {
        let mut a = Self::default();
        let mut parts = raw.split('.');
        if let Some(p) = parts.next() {
            if super::palette::known(p) {
                a.palette = p.to_string();
            }
        }
        if let Some(m) = parts.next() {
            a.mode = match m {
                "system" => "system",
                "light" => "light",
                _ => "dark",
            };
        }
        a.compact = parts.next() == Some("compact");
        a
    }

    pub fn from_headers(headers: &HeaderMap) -> Self {
        cookie(headers, APPEARANCE_COOKIE)
            .map(|v| Self::parse(&v))
            .unwrap_or_default()
    }

    /// Initial `color-scheme` for the root element.
    pub fn scheme(&self) -> &'static str {
        match self.mode {
            "light" => "light",
            "system" => "light dark",
            _ => "dark",
        }
    }
}

fn cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    raw.split(';').map(str::trim).find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == name).then(|| v.to_string())
    })
}

/// One navigation entry.
#[derive(Debug, Clone)]
pub struct NavEntry {
    pub label: &'static str,
    pub href: &'static str,
    pub icon: &'static str,
    pub current: bool,
}

/// One collapsible navigation group.
#[derive(Debug, Clone)]
pub struct NavGroup {
    pub name: &'static str,
    pub entries: Vec<NavEntry>,
    pub open: bool,
}

/// A group name and its (label, href, icon) entries.
pub type NavSpec = (
    &'static str,
    &'static [(&'static str, &'static str, &'static str)],
);

/// SPEC-4.3.64: the navigation groups and their entries.
pub const GROUPS: [NavSpec; 2] = [
    (
        "Operate",
        &[
            ("Overview", "/", "grid"),
            ("Runs", "/runs", "play"),
            ("Actions", "/actions", "zap"),
            ("Logs", "/logs", "file"),
        ],
    ),
    ("Insights", &[("Reports", "/reports", "chart")]),
];

/// SPEC-4.3.66: the activity indicator.
#[derive(Debug, Clone, Default)]
pub struct Activity {
    pub kind: &'static str,
    pub label: String,
}

/// Everything the shared layout needs for one request.
#[derive(Debug, Clone, Default)]
pub struct Shell {
    pub appearance: Appearance,
    pub path: String,
    pub wants_html: bool,
    pub signed_in: bool,
    pub has_logout: bool,
    pub username: Option<String>,
    pub account_id: i64,
    pub current: &'static str,
    pub groups: Vec<NavGroup>,
    pub admin_current: bool,
    pub activity: Activity,
    pub prefs: HashMap<String, String>,
    pub whats_new: bool,
}

impl Shell {
    pub fn palettes(&self) -> Vec<(&'static str, &'static str, bool)> {
        super::palette::PALETTES
            .iter()
            .map(|p| (p.id, p.name, p.id == self.appearance.palette))
            .collect()
    }

    pub fn modes(&self) -> Vec<(&'static str, &'static str, bool)> {
        [("system", "System"), ("light", "Light"), ("dark", "Dark")]
            .into_iter()
            .map(|(id, l)| (id, l, id == self.appearance.mode))
            .collect()
    }

    pub fn version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    pub fn build(&self) -> &'static str {
        env!("CLAUDE_RUN_GIT_SHA")
    }

    pub fn whats_new_id(&self) -> &'static str {
        WHATS_NEW_ID.unwrap_or("")
    }

    pub fn has_whats_new(&self) -> bool {
        WHATS_NEW_ID.is_some()
    }

    /// SPEC-4.3.73: true while the account has not dismissed the latest entry.
    pub fn whats_new_pending(&self) -> bool {
        WHATS_NEW_ID.is_some_and(|id| !whats_new_dismissed(&self.prefs, id))
    }

    pub fn tokens_css(&self) -> String {
        super::palette::css()
    }
}

tokio::task_local! {
    static SHELL: Arc<Shell>;
}

/// The current request's shell, or a signed-out default outside the middleware.
pub fn ctx() -> Arc<Shell> {
    SHELL
        .try_with(Arc::clone)
        .unwrap_or_else(|_| Arc::new(fallback()))
}

/// The shell when the middleware has run, for error rendering.
pub fn try_ctx() -> Option<Arc<Shell>> {
    SHELL.try_with(Arc::clone).ok()
}

fn fallback() -> Shell {
    let mut s = Shell {
        signed_in: true,
        ..Shell::default()
    };
    s.groups = groups_for("", &HashMap::new(), &HashMap::new());
    s
}

/// SPEC-4.3.72: a disclosure's remembered state, else `default`.
pub fn open(id: &str, default: bool) -> bool {
    match ctx().prefs.get(&format!("disc:{id}")).map(String::as_str) {
        Some("open") => true,
        Some("closed") => false,
        _ => default,
    }
}

/// Run `f` with an explicit shell, for pages rendered outside the middleware.
pub async fn scope<F: std::future::Future>(shell: Shell, f: F) -> F::Output {
    SHELL.scope(Arc::new(shell), f).await
}

/// SPEC-4.3.74: a signed-out shell carrying only the appearance.
pub fn signed_out(headers: &HeaderMap) -> Shell {
    Shell {
        appearance: Appearance::from_headers(headers),
        wants_html: true,
        ..Shell::default()
    }
}

/// The nav entry a path belongs to; admin pages return `Admin`.
pub fn current_for(path: &str) -> &'static str {
    let under = |p: &str| path == p || path.starts_with(&format!("{p}/"));
    if path == "/" {
        "Overview"
    } else if under("/runs") {
        "Runs"
    } else if under("/actions") {
        "Actions"
    } else if under("/logs") {
        "Logs"
    } else if under("/reports") {
        "Reports"
    } else if under("/admin")
        || under("/settings")
        || under("/secrets")
        || under("/access")
        || under("/status")
        || under("/about")
    {
        "Admin"
    } else {
        ""
    }
}

fn group_of(current: &str) -> Option<&'static str> {
    GROUPS
        .iter()
        .find(|(_, entries)| entries.iter().any(|(l, _, _)| *l == current))
        .map(|(g, _)| *g)
}

/// SPEC-4.3.64: which group starts collapsed, from 30-day visits per group.
/// Returns `None` when every group stays open.
pub fn collapsed_group(current: &str, visits: &HashMap<String, i64>) -> Option<&'static str> {
    let mut ranked: Vec<(usize, &'static str, i64, usize)> = GROUPS
        .iter()
        .enumerate()
        .map(|(i, (g, e))| (i, *g, visits.get(*g).copied().unwrap_or(0), e.len()))
        .collect();
    // Most used first; ties go to more entries, then the earlier group.
    ranked.sort_by(|a, b| b.2.cmp(&a.2).then(b.3.cmp(&a.3)).then(a.0.cmp(&b.0)));
    let most = ranked.first()?.1;
    let least = ranked.last()?.1;
    if least == most || Some(least) == group_of(current) {
        None
    } else {
        Some(least)
    }
}

fn groups_for(
    current: &'static str,
    prefs: &HashMap<String, String>,
    visits: &HashMap<String, i64>,
) -> Vec<NavGroup> {
    let shut = collapsed_group(current, visits);
    GROUPS
        .iter()
        .map(|(name, entries)| {
            let holds_current = entries.iter().any(|(l, _, _)| *l == current);
            let open = if holds_current {
                true
            } else {
                match prefs.get(&format!("nav:{name}")).map(String::as_str) {
                    Some("open") => true,
                    Some("closed") => false,
                    _ => shut != Some(*name),
                }
            };
            NavGroup {
                name,
                entries: entries
                    .iter()
                    .map(|(label, href, icon)| NavEntry {
                        label,
                        href,
                        icon,
                        current: *label == current,
                    })
                    .collect(),
                open,
            }
        })
        .collect()
}

fn is_signed_out_path(path: &str) -> bool {
    matches!(
        path,
        "/login" | "/login/2fa" | "/logout" | "/setup" | "/account/2fa/setup"
    ) || path.starts_with("/invite/")
        // `require_token` (src/auth.rs) never attaches an `Account` extension
        // for these: they are exempt from the gate entirely, so a request
        // that falls through to this layer's 404 fallback here (an unmatched
        // path under one of these prefixes) is never actually authenticated,
        // unlike every other path this layer sees, which the gate has
        // already authenticated one way or another by the time it gets here.
        || path.starts_with("/webhooks/")
        || path.starts_with("/api/peer/")
}

fn wants_html(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/html"))
}

/// SPEC-4.3.64 through SPEC-4.3.66: build the request's shell and run the handler inside it.
pub async fn layer(State(pool): State<Option<DbPool>>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    let path = req.uri().path().to_string();
    let html = wants_html(headers);
    let account = req.extensions().get::<crate::web_admin::Account>().cloned();
    let mut shell = Shell {
        appearance: Appearance::from_headers(headers),
        signed_in: !is_signed_out_path(&path),
        has_logout: req.extensions().get::<GatePresent>().is_some(),
        username: account.as_ref().map(|a| a.username.clone()),
        account_id: account.as_ref().map(|a| a.id).unwrap_or(0),
        wants_html: html,
        current: current_for(&path),
        path: path.clone(),
        ..Shell::default()
    };
    shell.admin_current = shell.current == "Admin";
    let page_view = req.method() == Method::GET
        && html
        && shell.signed_in
        && !headers.contains_key("hx-request")
        && !path.starts_with("/api/")
        && !path.starts_with("/static/");
    let mut visits = HashMap::new();
    if let (true, Some(pool)) = (page_view, pool.as_ref()) {
        if let Some(group) = group_of(shell.current) {
            if let Err(e) = record_visit(pool, shell.account_id, group).await {
                tracing::warn!(error = %e, "recording the page visit failed");
            }
        }
        match load_prefs(pool, shell.account_id).await {
            Ok(p) => shell.prefs = p,
            Err(e) => tracing::warn!(error = %e, "loading the account's UI preferences failed"),
        }
        match group_visits(pool, shell.account_id).await {
            Ok(v) => visits = v,
            Err(e) => tracing::warn!(error = %e, "reading the account's page visits failed"),
        }
        shell.activity = activity(pool).await;
        let forced = req
            .uri()
            .query()
            .is_some_and(|q| q.split('&').any(|kv| kv == "whats-new=1"));
        shell.whats_new = shell.current == "Overview"
            && WHATS_NEW_ID.is_some_and(|id| forced || !whats_new_dismissed(&shell.prefs, id));
    }
    shell.groups = groups_for(shell.current, &shell.prefs, &visits);
    let hx = headers.contains_key("hx-request");
    let shell = Arc::new(shell);
    // The fallback renders inside the scope: its templates read `ctx()`.
    SHELL
        .scope(shell.clone(), async move {
            let resp = next.run(req).await;
            if hx {
                return resp;
            }
            super::html_error_fallback(&shell, resp).await
        })
        .await
}

async fn activity(pool: &DbPool) -> Activity {
    match crate::state::global_pause_status(pool).await {
        Ok(Some(_)) => {
            return Activity {
                kind: "paused",
                label: "Paused".into(),
            }
        }
        Ok(None) => {}
        Err(e) => tracing::warn!(error = %e, "reading the global pause for the top bar failed"),
    }
    let n: Result<i64, sqlx::Error> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        "SELECT COUNT(*) FROM run_inflight_jobs",
    ))
    .fetch_one(pool)
    .await;
    match n {
        Ok(0) => Activity {
            kind: "idle",
            label: "Idle".into(),
        },
        Ok(n) => Activity {
            kind: "running",
            label: format!("Running {n} job{}", if n == 1 { "" } else { "s" }),
        },
        Err(e) => {
            tracing::warn!(error = %e, "counting in-flight jobs for the top bar failed");
            Activity {
                kind: "unknown",
                label: "Status unavailable".into(),
            }
        }
    }
}

/// SPEC-4.3.64 and SPEC-4.3.72: every remembered UI preference of one account.
pub async fn load_prefs(
    pool: &DbPool,
    account: i64,
) -> crate::error::Result<HashMap<String, String>> {
    let sql = crate::db::q(
        pool,
        "SELECT key, value FROM web_ui_prefs WHERE account_id = ?",
    );
    let rows: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_ref()))
        .bind(account)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().collect())
}

/// SPEC-4.3.73: the `whatsnew` preference holds the dismissed entry id, or `pending`.
fn whats_new_dismissed(prefs: &HashMap<String, String>, id: &str) -> bool {
    prefs.get("whatsnew").map(String::as_str) == Some(id)
}

/// True for a preference key and value the shell understands.
pub fn valid_pref(key: &str, value: &str) -> bool {
    let token = |s: &str, max: usize| {
        !s.is_empty() && s.len() <= max && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    if let Some(g) = key.strip_prefix("nav:") {
        GROUPS.iter().any(|(n, _)| *n == g) && matches!(value, "open" | "closed")
    } else if let Some(id) = key.strip_prefix("disc:") {
        token(id, 64) && matches!(value, "open" | "closed")
    } else if key == "whatsnew" {
        value == "pending" || WHATS_NEW_ID == Some(value)
    } else {
        false
    }
}

pub async fn set_pref(
    pool: &DbPool,
    account: i64,
    key: &str,
    value: &str,
) -> crate::error::Result<()> {
    let sql = crate::db::q(
        pool,
        "INSERT INTO web_ui_prefs (account_id, key, value, updated_at) VALUES (?, ?, ?, ?) \
         ON CONFLICT (account_id, key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
    );
    sqlx::query(sqlx::AssertSqlSafe(sql.as_ref()))
        .bind(account)
        .bind(key)
        .bind(value)
        .bind(chrono::Utc::now().to_rfc3339())
        .execute(pool)
        .await?;
    Ok(())
}

/// SPEC-4.3.64: count one page view and drop rows older than the 30-day window.
pub async fn record_visit(pool: &DbPool, account: i64, group: &str) -> crate::error::Result<()> {
    let today = chrono::Utc::now().date_naive();
    let cutoff = (today - chrono::Duration::days(30)).to_string();
    let sql = crate::db::q(
        pool,
        "INSERT INTO web_page_visits (account_id, day, nav_group, visits) VALUES (?, ?, ?, 1) \
         ON CONFLICT (account_id, day, nav_group) DO UPDATE SET visits = web_page_visits.visits + 1",
    );
    sqlx::query(sqlx::AssertSqlSafe(sql.as_ref()))
        .bind(account)
        .bind(today.to_string())
        .bind(group)
        .execute(pool)
        .await?;
    let prune = crate::db::q(pool, "DELETE FROM web_page_visits WHERE day < ?");
    sqlx::query(sqlx::AssertSqlSafe(prune.as_ref()))
        .bind(cutoff)
        .execute(pool)
        .await?;
    Ok(())
}

/// SPEC-4.3.64: page visits per group over the last 30 days.
pub async fn group_visits(
    pool: &DbPool,
    account: i64,
) -> crate::error::Result<HashMap<String, i64>> {
    let cutoff = (chrono::Utc::now().date_naive() - chrono::Duration::days(30)).to_string();
    let sql = crate::db::q(
        pool,
        "SELECT nav_group, SUM(visits) FROM web_page_visits WHERE account_id = ? AND day >= ? GROUP BY nav_group",
    );
    let rows: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_ref()))
        .bind(account)
        .bind(cutoff)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().collect())
}

#[derive(Deserialize)]
pub struct PrefForm {
    key: String,
    value: String,
}

/// POST `/ui/prefs`: remember one group, disclosure or "what is new" choice.
pub async fn prefs_save(
    State(s): State<super::WebState>,
    req_account: Option<axum::Extension<crate::web_admin::Account>>,
    Form(f): Form<PrefForm>,
) -> Response {
    if !valid_pref(&f.key, &f.value) {
        return (StatusCode::BAD_REQUEST, "unknown preference").into_response();
    }
    let account = req_account.map(|a| a.0.id).unwrap_or(0);
    match set_pref(&s.api.pool, account, &f.key, &f.value).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => {
            tracing::error!(error = %e, key = %f.key, "saving a UI preference failed");
            (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
        }
    }
}

/// SPEC-4.3.78: the fixed status icon set plus the navigation icons, as inline SVG.
pub fn icon(name: &str) -> String {
    let body = match name {
        "grid" => {
            r#"<rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/>"#
        }
        "play" => r#"<circle cx="12" cy="12" r="9"/><path d="m10 8 6 4-6 4z"/>"#,
        "zap" => r#"<path d="M13 2 4 14h7l-1 8 9-12h-7z"/>"#,
        "file" => {
            r#"<path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5M9 13h6M9 17h6"/>"#
        }
        "chart" => r#"<path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/>"#,
        "gear" => {
            r#"<circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.7 1.7 0 0 0 .3 1.8l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.8-.3 1.7 1.7 0 0 0-1 1.5V21a2 2 0 1 1-4 0v-.1a1.7 1.7 0 0 0-1.1-1.5 1.7 1.7 0 0 0-1.8.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.8 1.7 1.7 0 0 0-1.5-1H3a2 2 0 1 1 0-4h.1a1.7 1.7 0 0 0 1.5-1.1 1.7 1.7 0 0 0-.3-1.8l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.7 1.7 0 0 0 1.8.3H9a1.7 1.7 0 0 0 1-1.5V3a2 2 0 1 1 4 0v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.8-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-.3 1.8V9a1.7 1.7 0 0 0 1.5 1H21a2 2 0 1 1 0 4h-.1a1.7 1.7 0 0 0-1.5 1z"/>"#
        }
        "sparkle" => {
            r#"<path d="M12 3v4M12 17v4M3 12h4M17 12h4M6 6l2.5 2.5M15.5 15.5 18 18M6 18l2.5-2.5M15.5 8.5 18 6"/>"#
        }
        "braces" => {
            r#"<path d="M8 3H7a2 2 0 0 0-2 2v5a2 2 0 0 1-2 2 2 2 0 0 1 2 2v5a2 2 0 0 0 2 2h1M16 3h1a2 2 0 0 1 2 2v5a2 2 0 0 0 2 2 2 2 0 0 0-2 2v5a2 2 0 0 1-2 2h-1"/>"#
        }
        "sliders" => {
            r#"<path d="M4 6h10M18 6h2M4 12h4M12 12h8M4 18h12"/><circle cx="16" cy="6" r="2"/><circle cx="10" cy="12" r="2"/><circle cx="18" cy="18" r="2"/>"#
        }
        "key" => {
            r#"<circle cx="7.5" cy="15.5" r="4.5"/><path d="m10.7 12.3 9.3-9.3M17 6l3 3M14 9l2 2"/>"#
        }
        "users" => {
            r#"<circle cx="9" cy="8" r="4"/><path d="M2 21v-1a6 6 0 0 1 6-6h2a6 6 0 0 1 6 6v1M16 4a4 4 0 0 1 0 8M22 21v-1a6 6 0 0 0-4-5.7"/>"#
        }
        "pulse" => r#"<path d="M3 12h4l3-8 4 16 3-8h4"/>"#,
        "menu" => r#"<path d="M4 6h16M4 12h16M4 18h16"/>"#,
        "chev" => r#"<path d="M9 6l6 6-6 6"/>"#,
        "success" => r#"<path d="M20 6 9 17l-5-5"/>"#,
        "failure" => r#"<circle cx="12" cy="12" r="9"/><path d="m15 9-6 6M9 9l6 6"/>"#,
        "warning" => {
            r#"<path d="M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h16.9a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z"/><path d="M12 9v4M12 17h.01"/>"#
        }
        "information" => r#"<circle cx="12" cy="12" r="9"/><path d="M12 16v-4M12 8h.01"/>"#,
        "running" => r#"<path d="M22 12h-4l-3 9L9 3l-3 9H2"/>"#,
        "paused" => {
            r#"<rect x="6" y="5" width="4" height="14" rx="1"/><rect x="14" y="5" width="4" height="14" rx="1"/>"#
        }
        "cancelled" => r#"<circle cx="12" cy="12" r="9"/><path d="m5.6 5.6 12.8 12.8"/>"#,
        _ => r#"<circle cx="12" cy="12" r="9"/><path d="M12 16v-4M12 8h.01"/>"#,
    };
    let cls = if name == "chev" { "ic chev" } else { "ic" };
    format!(
        r#"<svg class="{cls}" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false">{body}</svg>"#
    )
}

/// SPEC-4.3.78: the icon a badge class carries.
pub fn badge_icon(class: &str) -> String {
    icon(match class {
        "ok" => "success",
        "bad" => "failure",
        "warn" => "warning",
        "pause" => "paused",
        "cancel" => "cancelled",
        "run" => "running",
        _ => "information",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn appearance_defaults_to_clarence_dark() {
        let a = Appearance::parse("");
        assert_eq!(a.palette, "clarence");
        assert_eq!(a.mode, "dark");
        assert!(!a.compact);
        let a = Appearance::parse("dusk.light.compact");
        assert_eq!(
            (a.palette.as_str(), a.mode, a.compact),
            ("dusk", "light", true)
        );
        let a = Appearance::parse("nope.weird");
        assert_eq!((a.palette.as_str(), a.mode), ("clarence", "dark"));
    }

    #[test]
    fn least_used_group_collapses_unless_current_or_most_used() {
        let none = HashMap::new();
        // No visits: the group with fewer entries starts collapsed.
        assert_eq!(collapsed_group("Overview", &none), Some("Insights"));
        // Never the group holding the current page.
        assert_eq!(collapsed_group("Reports", &none), None);
        // Usage flips the ranking.
        let v: HashMap<String, i64> = [("Insights".into(), 9), ("Operate".into(), 2)].into();
        assert_eq!(collapsed_group("Reports", &v), Some("Operate"));
        assert_eq!(collapsed_group("Runs", &v), None);
    }

    #[test]
    fn current_entry_follows_the_path() {
        assert_eq!(current_for("/"), "Overview");
        assert_eq!(current_for("/runs/4/jobs/X/attempt/1"), "Runs");
        assert_eq!(current_for("/actions/new"), "Actions");
        assert_eq!(current_for("/settings/accounts"), "Admin");
        assert_eq!(current_for("/access"), "Admin");
        assert_eq!(current_for("/runsx"), "");
    }

    #[test]
    fn only_known_prefs_are_accepted() {
        assert!(valid_pref("nav:Operate", "closed"));
        assert!(!valid_pref("nav:Other", "closed"));
        assert!(valid_pref("disc:run-steps", "open"));
        assert!(!valid_pref("disc:bad key", "open"));
        assert!(!valid_pref("disc:x", "maybe"));
        assert!(!valid_pref("other", "open"));
        assert!(valid_pref("whatsnew", "pending"));
        assert_eq!(
            WHATS_NEW_ID.is_some_and(|id| valid_pref("whatsnew", id)),
            WHATS_NEW_ID.is_some()
        );
        assert!(!valid_pref("whatsnew", "older-entry"));
    }

    #[test]
    fn footer_link_shows_until_the_latest_entry_is_dismissed() {
        let Some(id) = WHATS_NEW_ID else { return };
        let mut sh = Shell::default();
        assert!(sh.whats_new_pending());
        sh.prefs.insert("whatsnew".into(), "older-entry".into());
        assert!(sh.whats_new_pending(), "a new entry brings the link back");
        sh.prefs.insert("whatsnew".into(), "pending".into());
        assert!(sh.whats_new_pending());
        sh.prefs.insert("whatsnew".into(), id.into());
        assert!(!sh.whats_new_pending());
        assert!(sh.has_whats_new(), "the account menu item stays");
    }
}
