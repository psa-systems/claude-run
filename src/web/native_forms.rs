//! Implements SPEC-4.3.13 through SPEC-4.3.18. Structured editors for the native action kinds
//! other than `youtrack`: `closed-issue-summary`.
//!
//! Same shape as the YouTrack editor in the parent module: a route pair
//! (`/actions/new/<kind>` to create, `/actions/:name/edit` to edit), one
//! template per kind, and a `<kind>_form_to_yaml` builder that emits `kind:`
//! plus the `native:` block. The shared widgets (secret dropdown, schedule /
//! limits / output / claude blocks) live in `templates/form_macros.html` and are
//! imported by every editor template, including the YouTrack one.
//!
//! Every save runs the generated YAML through `crate::action::validate_str` and
//! the same write + re-index path the raw editor uses, so a form can never write
//! a file the raw editor would reject.
//!
//! Bodies are read with `RawForm` and decoded into ordered key/value pairs
//! instead of `Form<T>`.

use askama::Template;
use axum::extract::{RawForm, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Redirect, Response};

use super::{
    indexed_action_path, prune_yaml, safe_action_stem, set_or_remove, set_scalar_or_remove,
    yaml_editor_with, WebError, WebState,
};
use crate::action::{
    Action, ClaudeBlock, ClosedIssueSummaryConfig, Concurrency, Limits, NativeConfig, OutputBlock,
};

// ---- owned keys -----------------------------------------------------------

/// SPEC-4.3.81: every schema key the structured editors own, with the form field that edits it.
/// An empty field names a key with no input: `kind` is fixed by the editor, and the deprecated
/// keys are reset on save. A test derives the schema's key list and fails on any gap.
pub(super) const COMMON_KEYS: &[(&str, &str)] = &[
    ("name", "name"),
    ("kind", ""),
    ("enabled", "enabled"),
    ("workdir_base", "workdir_base"),
    ("link_template", "link_template"),
    ("dedup_key", "dedup_key"),
    ("schedule.kind", "schedule_kind"),
    ("schedule.spec", "schedule_spec"),
    ("claude.cwd", "claude_cwd"),
    ("claude.allowed_tools", "claude_allowed_tools"),
    ("claude.permission_mode", "claude_permission_mode"),
    ("claude.model", "claude_model"),
    ("claude.effort", "claude_effort"),
    ("claude.autocompact", "claude_autocompact"),
    ("output.file", "output_file"),
    ("limits.max_attempts_per_key", "limit_max_attempts_per_key"),
    ("limits.max_runs_per_day", "limit_max_runs_per_day"),
    (
        "limits.claude_timeout_seconds",
        "limit_claude_timeout_seconds",
    ),
    ("limits.daily_budget_usd", "limit_daily_budget_usd"),
    ("limits.run_budget_usd", "limit_run_budget_usd"),
    ("limits.budget_warn_fraction", "limit_budget_warn_fraction"),
    ("limits.max_issues_per_run", "limit_max_issues_per_run"),
    (
        "limits.review_timeout_seconds",
        "limit_review_timeout_seconds",
    ),
    ("limits.step_timeout_seconds", "limit_step_timeout_seconds"),
    ("concurrency.max_parallel", "concurrency_max_parallel"),
    ("concurrency.key", "concurrency_key"),
    (
        "concurrency.max_ci_in_flight_per_repo",
        "concurrency_max_ci_in_flight_per_repo",
    ),
];

/// SPEC-4.3.81: the `native` keys of `kind: youtrack`.
pub(super) const YOUTRACK_KEYS: &[(&str, &str)] = &[
    ("native.youtrack.base_url", "yt_base_url"),
    ("native.youtrack.token_ref", "yt_token_ref"),
    ("native.youtrack.query", "yt_query"),
    ("native.youtrack.custom_field", "yt_custom_field"),
    ("native.youtrack.audit_project", "yt_audit_project"),
    ("native.youtrack.audit_target_type", "yt_audit_target_type"),
    ("native.youtrack.assignee", "yt_assignee"),
    ("native.youtrack.prompt", "yt_prompt"),
    ("native.youtrack.prompt_preset", "yt_prompt_preset"),
    ("native.youtrack.write_projects", "yt_write_projects"),
    ("native.youtrack.install_hooks", "yt_install_hooks"),
    ("native.youtrack.check_command_env", "yt_check_command_env"),
    (
        "native.youtrack.install_hooks_command_env",
        "yt_install_hooks_command_env",
    ),
    ("native.youtrack.states.queued", "state_queued"),
    ("native.youtrack.states.working", "state_working"),
    ("native.youtrack.states.code_review", "state_code_review"),
    ("native.youtrack.states.needs_review", "state_needs_review"),
    ("native.youtrack.states.failed", "state_failed"),
    ("native.youtrack.states.done", "state_done"),
    ("native.youtrack.states.no_code", "state_no_code"),
    (
        "native.youtrack.states.delivery_blocked",
        "state_delivery_blocked",
    ),
    ("native.youtrack.states.in_progress", "state_in_progress"),
    ("native.youtrack.states.state_done", ""),
    ("native.youtrack.automerge.enabled", "automerge_enabled"),
    ("native.youtrack.automerge.wait_seconds", ""),
    ("native.youtrack.automerge.check_interval_seconds", ""),
    (
        "native.youtrack.automerge.finalize_status_timeout_secs",
        "automerge_finalize_status_timeout_secs",
    ),
    (
        "native.youtrack.automerge.branch_up_to_date",
        "automerge_branch_up_to_date",
    ),
    ("native.youtrack.dependencies.enabled", "deps_enabled"),
    (
        "native.youtrack.dependencies.recheck_timeout",
        "deps_recheck_timeout",
    ),
    ("native.youtrack.dependencies.block_on", "deps_block_on"),
    (
        "native.youtrack.dependencies.block_cross_project",
        "deps_block_cross_project",
    ),
    (
        "native.youtrack.dependencies.settle_parked",
        "deps_settle_parked",
    ),
    ("native.youtrack.tags.needs_info", "tags_needs_info"),
    (
        "native.youtrack.privacy.forge.repo.public.remove_private_references",
        "privacy_public_remove_private_references",
    ),
    (
        "native.youtrack.privacy.forge.repo.public.include_system_references",
        "privacy_public_include_system_references",
    ),
    (
        "native.youtrack.privacy.forge.repo.public.include_ac",
        "privacy_public_include_ac",
    ),
    (
        "native.youtrack.privacy.forge.repo.private.remove_private_references",
        "privacy_private_remove_private_references",
    ),
    (
        "native.youtrack.privacy.forge.repo.private.include_system_references",
        "privacy_private_include_system_references",
    ),
    (
        "native.youtrack.privacy.forge.repo.private.include_ac",
        "privacy_private_include_ac",
    ),
    ("native.forgejo.base_url", "fj_base_url"),
    ("native.forgejo.token_ref", "fj_token_ref"),
    ("native.forgejo.pr_strategy", "fj_pr_strategy"),
    ("native.github.hosts", "github_hosts"),
    ("native.github.mcp_endpoint", "github_mcp_endpoint"),
    ("native.github.token_ref", "github_token_ref"),
];

/// SPEC-4.3.81: the `native` keys of `kind: closed-issue-summary`.
pub(super) const CLOSED_ISSUE_KEYS: &[(&str, &str)] = &[
    ("native.enabled", "native_enabled"),
    ("native.parents", "parents"),
    ("native.query", "query"),
    ("native.custom_field", "custom_field"),
    ("native.done_label", "done_label"),
    ("native.failed_label", "failed_label"),
    ("native.projects", "projects"),
    ("native.window_days", "window_days"),
    ("native.report_project", "report_project"),
    ("native.link_type", "link_type"),
    ("native.summary_template", "summary_template"),
    ("native.max_listed_per_project", "max_listed_per_project"),
];

/// Top-level keys of the scripted pipeline. A native kind runs none of them, so no native editor
/// owns them and they are neither flagged nor rewritten.
pub(super) const PIPELINE_KEYS: &[&str] =
    &["env", "secrets", "input", "filter", "pre", "prompt", "post"];

/// Every leaf key path of `value`, dotted. An empty mapping holds no key.
fn leaf_paths(value: &serde_yaml::Value, prefix: &str, out: &mut Vec<String>) {
    let Some(map) = value.as_mapping() else {
        out.push(prefix.to_string());
        return;
    };
    for (k, v) in map {
        let key = match k.as_str() {
            Some(k) => k.to_string(),
            None => format!("{k:?}"),
        };
        let path = if prefix.is_empty() {
            key
        } else {
            format!("{prefix}.{key}")
        };
        leaf_paths(v, &path, out);
    }
}

/// SPEC-4.3.83: the first key of a schema-valid `yaml` that the structured editor of its kind
/// has no field for, or `None` when every key is owned. A YAML that does not parse as a mapping
/// has no such key: schema validation reports it.
pub(super) fn unrepresentable(yaml: &str) -> Option<String> {
    let value: serde_yaml::Value = serde_yaml::from_str(yaml).ok()?;
    let top = value.as_mapping()?;
    let kind_keys: &[(&str, &str)] = match top.get("native").and_then(|n| n.as_mapping()) {
        Some(n)
            if n.contains_key("youtrack")
                || n.contains_key("forgejo")
                || n.contains_key("github") =>
        {
            YOUTRACK_KEYS
        }
        _ => CLOSED_ISSUE_KEYS,
    };
    let mut paths = Vec::new();
    for (k, v) in top {
        let key = k.as_str().map_or_else(|| format!("{k:?}"), str::to_string);
        if PIPELINE_KEYS.contains(&key.as_str()) {
            continue;
        }
        leaf_paths(v, &key, &mut paths);
    }
    paths.into_iter().find(|p| {
        !COMMON_KEYS
            .iter()
            .chain(kind_keys)
            .any(|(owned, _)| owned == p)
    })
}

// ---- form body decoding ---------------------------------------------------

/// A decoded `application/x-www-form-urlencoded` body as ordered pairs, keeping
/// repeated keys.
struct FormPairs(Vec<(String, String)>);

impl FormPairs {
    fn parse(body: &[u8]) -> Result<Self, String> {
        serde_urlencoded::from_bytes::<Vec<(String, String)>>(body)
            .map(FormPairs)
            .map_err(|e| format!("malformed form submission: {e}"))
    }

    /// The first value posted for `key`, or `""` when the field is absent.
    fn get(&self, key: &str) -> String {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    }

    /// Whether a checkbox was ticked (the browser omits an unchecked box).
    fn checked(&self, key: &str) -> bool {
        self.0.iter().any(|(k, _)| k == key)
    }
}

// ---- shared field helpers -------------------------------------------------

/// Trimmed value, or `None` when the box was left empty.
fn opt(raw: &str) -> Option<String> {
    let t = raw.trim();
    (!t.is_empty()).then(|| t.to_string())
}

/// Trimmed value, falling back to `default` when the box was left empty, so a
/// cleared required field never becomes an empty string.
fn or_default(raw: &str, default: String) -> String {
    opt(raw).unwrap_or(default)
}

/// One entry per non-blank line, for the list fields (repos, prefixes).
fn lines(raw: &str) -> Vec<String> {
    raw.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect()
}

/// Render a list field back into its one-per-line textarea value.
fn join_lines(items: &[String]) -> String {
    items.join("\n")
}

fn parse_usize(label: &str, raw: &str, default: usize) -> Result<usize, String> {
    match raw.trim() {
        "" => Ok(default),
        t => t
            .parse::<usize>()
            .map_err(|_| format!("{label} must be a whole number (got `{t}`)")),
    }
}

fn parse_opt_u32(label: &str, raw: &str) -> Result<Option<u32>, String> {
    match raw.trim() {
        "" => Ok(None),
        t => t
            .parse::<u32>()
            .map(Some)
            .map_err(|_| format!("{label} must be a whole number (got `{t}`)")),
    }
}

/// The dollar / fraction analogue of [`parse_opt_u32`].
fn parse_opt_f64(label: &str, raw: &str) -> Result<Option<f64>, String> {
    match raw.trim() {
        "" => Ok(None),
        t => t
            .parse::<f64>()
            .map(Some)
            .map_err(|_| format!("{label} must be a number (got `{t}`)")),
    }
}

// ---- blocks shared by every kind ------------------------------------------

/// SPEC-4.3.13 through SPEC-4.3.18: the generic `Action` blocks every structured editor surfaces:
/// identity, `workdir_base`, `link_template`, `schedule`, `claude`, `output`, and
/// `limits`. A kind that runs no agent session (`closed-issue-summary`) renders
/// no claude fields and passes `with_claude: false` so a hand-written block is
/// left untouched.
#[derive(Debug, Clone, Default)]
pub struct CommonForm {
    pub name: String,
    pub enabled: bool,
    pub workdir_base: String,
    pub link_template: String,
    /// Job field that makes two runs the same job (`dedup_key`).
    pub dedup_key: String,
    pub schedule_kind: String,
    pub schedule_spec: String,
    pub output_file: String,
    pub claude_cwd: String,
    pub claude_allowed_tools: String,
    pub claude_permission_mode: String,
    /// Per-action `--model`; blank inherits the global
    /// `config.claude.model`.
    pub claude_model: String,
    /// Per-action `--effort`; blank inherits the global
    /// `config.claude.effort`.
    pub claude_effort: String,
    /// Per-action `--autocompact`; blank inherits the global
    /// `config.claude.autocompact`, then the runner's bounded default.
    pub claude_autocompact: String,
    pub limit_max_attempts_per_key: String,
    pub limit_max_runs_per_day: String,
    pub limit_claude_timeout_seconds: String,
    pub limit_daily_budget_usd: String,
    /// Dollars ONE run may spend; blank inherits the daily budget.
    pub limit_run_budget_usd: String,
    /// Fraction of the per-run budget at which the run warns once.
    pub limit_budget_warn_fraction: String,
    /// Issues one run may create in the tracker.
    pub limit_max_issues_per_run: String,
    /// Timeout for the post-success review session; zero is rejected.
    pub limit_review_timeout_seconds: String,
    pub limit_step_timeout_seconds: String,
    pub concurrency_max_parallel: String,
    /// Comma-separated job-field names composing the concurrency key.
    pub concurrency_key: String,
    pub concurrency_max_ci_in_flight_per_repo: String,
}

impl CommonForm {
    /// A new action: enabled, with the concurrency block seeded from its defaults.
    fn defaults() -> Self {
        let c = Concurrency::default();
        Self {
            enabled: true,
            concurrency_max_parallel: c.max_parallel.to_string(),
            concurrency_key: c.key.join(", "),
            concurrency_max_ci_in_flight_per_repo: c.max_ci_in_flight_per_repo.to_string(),
            ..Self::default()
        }
    }

    fn from_pairs(p: &FormPairs) -> Self {
        Self {
            name: p.get("name"),
            enabled: p.checked("enabled"),
            workdir_base: p.get("workdir_base"),
            link_template: p.get("link_template"),
            dedup_key: p.get("dedup_key"),
            schedule_kind: p.get("schedule_kind"),
            schedule_spec: p.get("schedule_spec"),
            output_file: p.get("output_file"),
            claude_cwd: p.get("claude_cwd"),
            claude_allowed_tools: p.get("claude_allowed_tools"),
            claude_permission_mode: p.get("claude_permission_mode"),
            claude_model: p.get("claude_model"),
            claude_effort: p.get("claude_effort"),
            claude_autocompact: p.get("claude_autocompact"),
            limit_max_attempts_per_key: p.get("limit_max_attempts_per_key"),
            limit_max_runs_per_day: p.get("limit_max_runs_per_day"),
            limit_claude_timeout_seconds: p.get("limit_claude_timeout_seconds"),
            limit_daily_budget_usd: p.get("limit_daily_budget_usd"),
            limit_run_budget_usd: p.get("limit_run_budget_usd"),
            limit_budget_warn_fraction: p.get("limit_budget_warn_fraction"),
            limit_max_issues_per_run: p.get("limit_max_issues_per_run"),
            limit_review_timeout_seconds: p.get("limit_review_timeout_seconds"),
            limit_step_timeout_seconds: p.get("limit_step_timeout_seconds"),
            concurrency_max_parallel: p.get("concurrency_max_parallel"),
            concurrency_key: p.get("concurrency_key"),
            concurrency_max_ci_in_flight_per_repo: p.get("concurrency_max_ci_in_flight_per_repo"),
        }
    }

    fn from_action(a: &Action) -> Self {
        let s = |o: &Option<String>| o.clone().unwrap_or_default();
        let n = |o: Option<u32>| o.map(|v| v.to_string()).unwrap_or_default();
        let f = |o: Option<f64>| o.map(|v| v.to_string()).unwrap_or_default();
        Self {
            name: a.name.clone(),
            enabled: a.enabled,
            workdir_base: s(&a.workdir_base),
            link_template: s(&a.link_template),
            dedup_key: s(&a.dedup_key),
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
            output_file: s(&a.output.file),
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
            limit_step_timeout_seconds: n(a.limits.step_timeout_seconds),
            concurrency_max_parallel: a.concurrency.max_parallel.to_string(),
            concurrency_key: a.concurrency.key.join(", "),
            concurrency_max_ci_in_flight_per_repo: a
                .concurrency
                .max_ci_in_flight_per_repo
                .to_string(),
        }
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: "An edit overlays only the fields the form owns onto the
/// existing YAML mapping ... every other key in the file is untouched." Also
/// rejects an unrecognized `schedule_kind` rather than silently ignoring it.
fn apply_common(map: &mut serde_yaml::Mapping, c: &CommonForm) -> Result<(), String> {
    use serde_yaml::Value;

    map.insert(Value::from("name"), Value::from(c.name.trim()));
    set_scalar_or_remove(map, "workdir_base", opt(&c.workdir_base));
    set_scalar_or_remove(map, "link_template", opt(&c.link_template));
    set_scalar_or_remove(map, "dedup_key", opt(&c.dedup_key));
    map.insert(Value::from("enabled"), Value::from(c.enabled));

    match c.schedule_kind.trim() {
        "" | "none" => {
            map.remove("schedule");
        }
        kind @ ("interval" | "cron" | "manual") => {
            let mut sm = serde_yaml::Mapping::new();
            sm.insert(Value::from("kind"), Value::from(kind));
            if let Some(spec) = opt(&c.schedule_spec) {
                sm.insert(Value::from("spec"), Value::from(spec));
            }
            map.insert(Value::from("schedule"), Value::Mapping(sm));
        }
        other => return Err(format!("unknown schedule kind `{other}`")),
    }

    let output = OutputBlock {
        file: opt(&c.output_file),
    };
    set_or_remove(
        map,
        "output",
        prune_yaml(serde_yaml::to_value(&output).map_err(|e| e.to_string())?),
    );

    let claude = ClaudeBlock {
        cwd: opt(&c.claude_cwd),
        allowed_tools: opt(&c.claude_allowed_tools),
        permission_mode: opt(&c.claude_permission_mode),
        model: opt(&c.claude_model),
        effort: opt(&c.claude_effort),
        autocompact: opt(&c.claude_autocompact),
    };
    set_or_remove(
        map,
        "claude",
        prune_yaml(serde_yaml::to_value(&claude).map_err(|e| e.to_string())?),
    );

    let limits = Limits {
        max_attempts_per_key: parse_opt_u32("Max attempts per key", &c.limit_max_attempts_per_key)?,
        max_runs_per_day: parse_opt_u32("Max runs per day", &c.limit_max_runs_per_day)?,
        claude_timeout_seconds: parse_opt_u32(
            "Claude timeout (seconds)",
            &c.limit_claude_timeout_seconds,
        )?,
        daily_budget_usd: match c.limit_daily_budget_usd.trim() {
            "" => None,
            t => Some(
                t.parse::<f64>()
                    .map_err(|_| format!("Daily budget (USD) must be a number (got `{t}`)"))?,
            ),
        },
        run_budget_usd: parse_opt_f64("Per-run budget (USD)", &c.limit_run_budget_usd)?,
        budget_warn_fraction: parse_opt_f64(
            "Budget warning fraction",
            &c.limit_budget_warn_fraction,
        )?,
        max_issues_per_run: parse_opt_u32("Max issues per run", &c.limit_max_issues_per_run)?,
        review_timeout_seconds: match parse_opt_u32(
            "Review timeout (seconds)",
            &c.limit_review_timeout_seconds,
        )? {
            Some(0) => return Err("Review timeout (seconds) must be at least 1".to_string()),
            v => v,
        },
        step_timeout_seconds: match parse_opt_u32(
            "Step timeout (seconds)",
            &c.limit_step_timeout_seconds,
        )? {
            Some(0) => return Err("Step timeout (seconds) must be at least 1".to_string()),
            v => v,
        },
    };
    set_or_remove(
        map,
        "limits",
        prune_yaml(serde_yaml::to_value(&limits).map_err(|e| e.to_string())?),
    );

    let d = Concurrency::default();
    let key: Vec<String> = c
        .concurrency_key
        .split(',')
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(str::to_string)
        .collect();
    let concurrency = Concurrency {
        max_parallel: parse_opt_u32("Max parallel", &c.concurrency_max_parallel)?
            .unwrap_or(d.max_parallel),
        key: if key.is_empty() { d.key.clone() } else { key },
        max_ci_in_flight_per_repo: parse_opt_u32(
            "Max CI in flight per repo",
            &c.concurrency_max_ci_in_flight_per_repo,
        )?
        .unwrap_or(d.max_ci_in_flight_per_repo),
    };
    // The default block is omitted so a freshly created file stays minimal.
    let concurrency_val = if concurrency == d {
        None
    } else {
        prune_yaml(serde_yaml::to_value(&concurrency).map_err(|e| e.to_string())?)
    };
    set_or_remove(map, "concurrency", concurrency_val);
    Ok(())
}

/// SPEC-4.3.13 through SPEC-4.3.18: backing form for `kind: closed-issue-summary`.
#[derive(Debug, Clone, Default)]
pub struct ClosedIssueSummaryForm {
    pub common: CommonForm,
    pub native_enabled: bool,
    pub parents: String,
    pub query: String,
    pub custom_field: String,
    pub done_label: String,
    pub failed_label: String,
    pub projects: String,
    pub window_days: String,
    pub report_project: String,
    pub link_type: String,
    pub summary_template: String,
    pub max_listed_per_project: String,
}

impl ClosedIssueSummaryForm {
    fn defaults() -> Self {
        let d = ClosedIssueSummaryConfig::default();
        Self {
            common: CommonForm::defaults(),
            native_enabled: d.enabled,
            parents: String::new(),
            query: d.query,
            custom_field: d.custom_field,
            done_label: d.done_label,
            failed_label: d.failed_label,
            projects: String::new(),
            window_days: d.window_days.to_string(),
            report_project: String::new(),
            link_type: d.link_type,
            summary_template: d.summary_template,
            max_listed_per_project: d.max_listed_per_project.to_string(),
        }
    }

    fn from_pairs(p: &FormPairs) -> Self {
        Self {
            common: CommonForm::from_pairs(p),
            native_enabled: p.checked("native_enabled"),
            parents: p.get("parents"),
            query: p.get("query"),
            custom_field: p.get("custom_field"),
            done_label: p.get("done_label"),
            failed_label: p.get("failed_label"),
            projects: p.get("projects"),
            window_days: p.get("window_days"),
            report_project: p.get("report_project"),
            link_type: p.get("link_type"),
            summary_template: p.get("summary_template"),
            max_listed_per_project: p.get("max_listed_per_project"),
        }
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: prefill from a loaded action, or `None` when it is not a
/// `closed-issue-summary`.
pub fn action_to_closed_issue_summary_form(a: &Action) -> Option<ClosedIssueSummaryForm> {
    let NativeConfig::ClosedIssueSummary(c) = a.native.as_ref()? else {
        return None;
    };
    Some(ClosedIssueSummaryForm {
        common: CommonForm::from_action(a),
        native_enabled: c.enabled,
        parents: join_lines(&c.parents),
        query: c.query.clone(),
        custom_field: c.custom_field.clone(),
        done_label: c.done_label.clone(),
        failed_label: c.failed_label.clone(),
        projects: join_lines(&c.projects),
        window_days: c.window_days.to_string(),
        report_project: c.report_project.clone().unwrap_or_default(),
        link_type: c.link_type.clone(),
        summary_template: c.summary_template.clone(),
        max_listed_per_project: c.max_listed_per_project.to_string(),
    })
}

/// SPEC-4.3.13 through SPEC-4.3.18: "A cleared text field whose config key has a documented
/// default ... is written back as that default rather than as an empty
/// string; a cleared field with no default ... removes the key instead."
pub fn closed_issue_summary_form_to_yaml(
    mut base: serde_yaml::Value,
    form: &ClosedIssueSummaryForm,
) -> Result<String, String> {
    use serde_yaml::Value;

    let map = base
        .as_mapping_mut()
        .ok_or_else(|| "the action file is not a YAML mapping".to_string())?;
    let d = ClosedIssueSummaryConfig::default();
    let native = ClosedIssueSummaryConfig {
        enabled: form.native_enabled,
        parents: lines(&form.parents),
        query: form.query.trim().to_string(),
        custom_field: or_default(&form.custom_field, d.custom_field),
        done_label: or_default(&form.done_label, d.done_label),
        failed_label: or_default(&form.failed_label, d.failed_label),
        projects: lines(&form.projects),
        // Always written (a number never prunes away): `window_days` is what
        // disambiguates this variant from the other native configs under the
        // untagged `native:` key.
        window_days: u32::try_from(parse_usize(
            "Window days",
            &form.window_days,
            d.window_days as usize,
        )?)
        .map_err(|_| "Window days is too large".to_string())?,
        report_project: opt(&form.report_project),
        link_type: or_default(&form.link_type, d.link_type),
        summary_template: or_default(&form.summary_template, d.summary_template),
        max_listed_per_project: parse_usize(
            "Max listed per project",
            &form.max_listed_per_project,
            d.max_listed_per_project,
        )?,
    };
    map.insert(Value::from("kind"), Value::from("closed-issue-summary"));
    map.insert(Value::from("native"), native_value(&native)?);
    apply_common(map, &form.common)?;
    serde_yaml::to_string(&base).map_err(|e| e.to_string())
}

/// Serialize a native config and drop its unset keys.
fn native_value<T: serde::Serialize>(cfg: &T) -> Result<serde_yaml::Value, String> {
    let val = serde_yaml::to_value(cfg).map_err(|e| e.to_string())?;
    Ok(prune_yaml(val).unwrap_or_else(|| serde_yaml::Value::Mapping(serde_yaml::Mapping::new())))
}

// ---- templates ------------------------------------------------------------

#[derive(Template)]
#[template(path = "closed_issue_summary_editor.html")]
struct ClosedIssueSummaryTpl {
    version: &'static str,
    heading: String,
    post_url: String,
    form: ClosedIssueSummaryForm,
    error: Option<String>,
    name: Option<String>,
}

/// Heading and POST target for a create (`None`) or an edit.
fn urls(name: Option<&String>, kind: &str) -> (String, String) {
    match name {
        Some(n) => (format!("Edit {n}"), format!("/actions/{n}/edit")),
        None => (format!("New {kind} action"), format!("/actions/new/{kind}")),
    }
}

// ---- write path (shared with the raw editor) ------------------------------

/// Outcome of a form submission: either the redirect to the saved action, or an
/// inline message to re-render the form with.
enum Saved {
    Redirect(Response),
    Rejected(String),
}

/// SPEC-4.3.13 through SPEC-4.3.18: "Every submitted form is serialized to YAML and run through the
/// same `validate_str` + write + re-index path the raw editor uses ... so a
/// structured save can never write a file the raw editor would reject."
async fn write_existing(s: &WebState, path: &str, yaml: &str) -> Result<Saved, WebError> {
    let loaded = match crate::action::validate_str(yaml, path) {
        Ok(l) => l,
        Err(e) => return Ok(Saved::Rejected(e.to_string())),
    };
    std::fs::write(path, yaml.as_bytes()).map_err(WebError::from)?;
    crate::daemon::scan_actions(&s.api.pool, &s.paths.actions_dir())
        .await
        .map_err(WebError::from)?;
    Ok(Saved::Redirect(
        Redirect::to(&format!("/actions/{}", loaded.action.name)).into_response(),
    ))
}

/// SPEC-4.3.13 through SPEC-4.3.18: "the destination filename is derived from the posted name via
/// `safe_action_stem` ... and a save is rejected if that file already exists,
/// rather than silently overwritten." Same checks and write path as
/// `action_create`.
async fn write_new(s: &WebState, yaml: &str) -> Result<Saved, WebError> {
    let loaded = match crate::action::validate_str(yaml, "<import>") {
        Ok(l) => l,
        Err(e) => return Ok(Saved::Rejected(e.to_string())),
    };
    let Some(stem) = safe_action_stem(&loaded.action.name) else {
        return Ok(Saved::Rejected(format!(
            "action name `{}` is not a safe filename (allowed: letters, digits, '-', '_', '.')",
            loaded.action.name
        )));
    };
    let actions_dir = s.paths.actions_dir();
    let dest = actions_dir.join(format!("{stem}.yml"));
    if dest.exists() {
        return Ok(Saved::Rejected(format!(
            "`{stem}.yml` already exists; edit it instead of importing a duplicate"
        )));
    }
    std::fs::create_dir_all(&actions_dir).map_err(WebError::from)?;
    std::fs::write(&dest, yaml.as_bytes()).map_err(WebError::from)?;
    crate::daemon::scan_actions(&s.api.pool, &actions_dir)
        .await
        .map_err(WebError::from)?;
    Ok(Saved::Redirect(
        Redirect::to(&format!("/actions/{}", loaded.action.name)).into_response(),
    ))
}

// ---- closed-issue-summary handlers ----------------------------------------

/// SPEC-4.3.13 through SPEC-4.3.18: renders the structured editor, re-rendering inline with
/// `error` on a rejected save instead of discarding the submission.
async fn render_closed_issue_summary(
    s: &WebState,
    status: StatusCode,
    name: Option<String>,
    form: ClosedIssueSummaryForm,
    error: Option<String>,
) -> Result<Response, WebError> {
    let (heading, post_url) = urls(name.as_ref(), "closed-issue-summary");
    let tpl = ClosedIssueSummaryTpl {
        version: s.api.version,
        heading,
        post_url,
        form,
        error,
        name,
    };
    Ok((status, Html(tpl.render().map_err(WebError::from)?)).into_response())
}

/// SPEC-4.3.13 through SPEC-4.3.18: `GET /actions/new/closed-issue-summary`, the structured
/// create form.
pub(super) async fn closed_issue_summary_new_page(
    State(s): State<WebState>,
) -> Result<Response, WebError> {
    render_closed_issue_summary(
        &s,
        StatusCode::OK,
        None,
        ClosedIssueSummaryForm::defaults(),
        None,
    )
    .await
}

/// SPEC-4.3.13 through SPEC-4.3.18: `POST /actions/new/closed-issue-summary`, the structured
/// create save.
pub(super) async fn closed_issue_summary_create(
    State(s): State<WebState>,
    RawForm(body): RawForm,
) -> Result<Response, WebError> {
    let pairs = match FormPairs::parse(&body) {
        Ok(p) => p,
        Err(msg) => {
            return render_closed_issue_summary(
                &s,
                StatusCode::UNPROCESSABLE_ENTITY,
                None,
                ClosedIssueSummaryForm::defaults(),
                Some(msg),
            )
            .await
        }
    };
    let form = ClosedIssueSummaryForm::from_pairs(&pairs);
    let empty = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
    let outcome = match closed_issue_summary_form_to_yaml(empty, &form) {
        Ok(yaml) if pairs.get("switch") == "yaml" => return yaml_editor_with(&s, None, yaml),
        Ok(yaml) => write_new(&s, &yaml).await?,
        Err(msg) => Saved::Rejected(msg),
    };
    match outcome {
        Saved::Redirect(r) => Ok(r),
        Saved::Rejected(msg) => {
            render_closed_issue_summary(&s, StatusCode::UNPROCESSABLE_ENTITY, None, form, Some(msg))
                .await
        }
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: `GET /actions/{name}/edit`, the structured editor's edit page,
/// for a `closed-issue-summary` action. `is_new` renders the create form with `action`'s values.
pub(super) async fn closed_issue_summary_edit_page(
    s: &WebState,
    name: String,
    action: &Action,
    is_new: bool,
) -> Result<Response, WebError> {
    let Some(form) = action_to_closed_issue_summary_form(action) else {
        return Ok(Redirect::to(&format!("/actions/{name}/edit/yaml")).into_response());
    };
    let name = (!is_new).then_some(name);
    render_closed_issue_summary(s, StatusCode::OK, name, form, None).await
}

/// SPEC-4.3.13 through SPEC-4.3.18: `POST /actions/{name}/edit`, the structured editor's edit
/// save. "If the on-disk YAML for an edited action fails to parse, the save
/// is rejected with a message pointing at the raw editor rather than
/// silently treated as an empty mapping."
pub(super) async fn closed_issue_summary_edit_save(
    s: &WebState,
    name: String,
    path: &str,
    body: &[u8],
) -> Result<Response, WebError> {
    let pairs = match FormPairs::parse(body) {
        Ok(p) => p,
        Err(msg) => {
            return render_closed_issue_summary(
                s,
                StatusCode::UNPROCESSABLE_ENTITY,
                Some(name),
                ClosedIssueSummaryForm::defaults(),
                Some(msg),
            )
            .await
        }
    };
    let form = ClosedIssueSummaryForm::from_pairs(&pairs);
    // An unparsable base must not become an empty mapping, matching
    // `youtrack_edit_save`: the save would drop every key the form does not show.
    let raw = std::fs::read_to_string(path).map_err(WebError::from)?;
    let base: serde_yaml::Value = match serde_yaml::from_str(&raw) {
        Ok(v) => v,
        Err(e) => {
            let msg = format!(
                "the action file on disk is not valid YAML, so a form save would drop the keys the form does not show; fix it in the YAML editor: {e}"
            );
            return render_closed_issue_summary(
                s,
                StatusCode::UNPROCESSABLE_ENTITY,
                Some(name),
                form,
                Some(msg),
            )
            .await;
        }
    };
    let outcome = match closed_issue_summary_form_to_yaml(base, &form) {
        Ok(yaml) if pairs.get("switch") == "yaml" => return yaml_editor_with(s, Some(name), yaml),
        Ok(yaml) => write_existing(s, path, &yaml).await?,
        Err(msg) => Saved::Rejected(msg),
    };
    match outcome {
        Saved::Redirect(r) => Ok(r),
        Saved::Rejected(msg) => {
            render_closed_issue_summary(
                s,
                StatusCode::UNPROCESSABLE_ENTITY,
                Some(name),
                form,
                Some(msg),
            )
            .await
        }
    }
}

// ---- edit dispatch --------------------------------------------------------

/// SPEC-4.3.13 through SPEC-4.3.18: a kind with a structured editor is edited through
/// `GET /actions/{name}/edit`; a kind with none (e.g. `scripted`) redirects to the YAML editor.
pub(super) async fn edit_page_for_kind(
    s: &WebState,
    name: String,
    action: &Action,
    is_new: bool,
) -> Result<Response, WebError> {
    match action.native {
        Some(NativeConfig::ClosedIssueSummary(_)) => {
            closed_issue_summary_edit_page(s, name, action, is_new).await
        }
        _ => Ok(Redirect::to(&format!("/actions/{name}/edit/yaml")).into_response()),
    }
}

/// SPEC-4.3.13 through SPEC-4.3.18: dispatches `POST /actions/{name}/edit` to the structured
/// editor matching the action's native kind, or redirects to the raw editor.
pub(super) async fn edit_save_for_kind(
    s: &WebState,
    name: String,
    path: &str,
    action: &Action,
    body: &[u8],
) -> Result<Response, WebError> {
    match action.native {
        Some(NativeConfig::ClosedIssueSummary(_)) => {
            closed_issue_summary_edit_save(s, name, path, body).await
        }
        _ => Ok(Redirect::to(&format!("/actions/{name}/edit/yaml")).into_response()),
    }
}

/// Resolve an indexed action to its file path and parsed form. A name the
/// daemon has not indexed, or a file that no longer parses, has no structured
/// editor.
/// Outcome of resolving an indexed action's file to a parsed [`Action`].
/// A file that fails to read or fails `validate_str` is
/// [`IndexedAction::Invalid`], carrying the reason, rather than collapsing into
/// the same "no form" case as an index entry with no path.
pub(super) enum IndexedAction {
    NotIndexed,
    Invalid(String),
    Loaded(String, Box<Action>),
}

/// SPEC-4.3.13 through SPEC-4.3.18: resolves an indexed action to its file path and parsed form,
/// distinguishing "no structured editor" (`NotIndexed`) from "file no longer
/// parses" (`Invalid`),.
pub(super) async fn indexed_action(s: &WebState, name: &str) -> Result<IndexedAction, WebError> {
    let Some(path) = indexed_action_path(&s.api.pool, name).await? else {
        return Ok(IndexedAction::NotIndexed);
    };
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(e) => return Ok(IndexedAction::Invalid(e.to_string())),
    };
    match crate::action::validate_str(&raw, &path) {
        Ok(loaded) => Ok(IndexedAction::Loaded(path, Box::new(loaded.action))),
        Err(e) => Ok(IndexedAction::Invalid(e.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::action::ActionKind;

    /// The shipped action file. Compiled in, so deleting or renaming it breaks
    /// the build rather than silently skipping its round-trip test.
    const SUMMARY_YML: &str = include_str!("../../actions/closed-issue-summary.yml");

    fn parsed(raw: &str) -> serde_yaml::Value {
        serde_yaml::from_str(raw).unwrap()
    }

    fn empty_base() -> serde_yaml::Value {
        serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
    }

    /// Every field of the loaded action survives a form round trip: same kind,
    /// same native config, same generic blocks.
    fn assert_same_action(before: &Action, after: &Action) {
        assert_eq!(after.kind, before.kind);
        assert_eq!(after.native, before.native);
        assert_eq!(
            serde_yaml::to_value(after).unwrap(),
            serde_yaml::to_value(before).unwrap()
        );
    }

    #[test]
    fn closed_issue_summary_round_trips_shipped_action() {
        let before = crate::action::validate_str(SUMMARY_YML, "<test>").unwrap();
        let form = action_to_closed_issue_summary_form(&before.action).expect("summary form");
        let yaml = closed_issue_summary_form_to_yaml(parsed(SUMMARY_YML), &form).unwrap();
        let after = crate::action::validate_str(&yaml, "<test>").unwrap();
        assert_eq!(after.action.kind, ActionKind::ClosedIssueSummary);
        assert_same_action(&before.action, &after.action);
    }

    /// Every field of each native config struct is exposed by its form: an
    /// action with every field set to a non-default value survives a prefill ->
    /// save round trip unchanged. A field the form forgot would fall back to its
    /// default here and fail the comparison.
    #[test]
    fn every_closed_issue_summary_field_survives_a_round_trip() {
        let raw = "\
name: report
kind: closed-issue-summary
enabled: false
native:
  enabled: false
  parents: [PROJ-100, DELTA-4]
  query: \"-Resolved AI Agent: Reporting\"
  custom_field: Reporter
  done_label: Filed
  failed_label: Broken
  projects: [CLAUDE, DELTA]
  window_days: 30
  report_project: RPT
  link_type: relates
  summary_template: \"weekly {start}\"
  max_listed_per_project: 7
workdir_base: /tmp/wd
output:
  file: o.jsonl
schedule:
  kind: interval
  spec: 6h
limits:
  max_runs_per_day: 3
";
        let before = crate::action::validate_str(raw, "<test>").unwrap();
        let form = action_to_closed_issue_summary_form(&before.action).unwrap();
        let yaml = closed_issue_summary_form_to_yaml(parsed(raw), &form).unwrap();
        let after = crate::action::validate_str(&yaml, "<test>").unwrap();
        assert_same_action(&before.action, &after.action);
    }

    #[test]
    fn prefill_rejects_a_mismatched_kind() {
        // Each prefill only handles its own kind; the dispatcher sends the rest
        // to the right editor (or the raw one).
        let yt = crate::action::validate_str("name: yt\nkind: youtrack\nnative: {}\n", "<test>")
            .unwrap()
            .action;
        assert!(action_to_closed_issue_summary_form(&yt).is_none());
    }

    #[test]
    fn defaults_create_a_valid_action_of_each_kind() {
        // The blank new-action forms only need a name to save.
        let mut f = ClosedIssueSummaryForm::defaults();
        f.common.name = "report".to_string();
        let yaml = closed_issue_summary_form_to_yaml(empty_base(), &f).unwrap();
        let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
        // `window_days` is a number, so it never prunes away: it is what
        // disambiguates this variant under the untagged `native:` key, and an
        // otherwise-empty reporting config must still resolve to this kind.
        assert_eq!(loaded.action.kind, ActionKind::ClosedIssueSummary);
    }

    #[test]
    fn bad_number_is_reported_inline() {
        let mut f = ClosedIssueSummaryForm::defaults();
        f.common.name = "report".to_string();
        f.window_days = "lots".to_string();
        let err = closed_issue_summary_form_to_yaml(empty_base(), &f).unwrap_err();
        assert!(err.contains("Window days"), "{err}");
    }

    #[test]
    fn cleared_required_fields_fall_back_to_defaults() {
        let d = ClosedIssueSummaryConfig::default();
        let mut f = ClosedIssueSummaryForm::defaults();
        f.common.name = "report".to_string();
        f.custom_field = String::new();
        f.link_type = String::new();
        let yaml = closed_issue_summary_form_to_yaml(empty_base(), &f).unwrap();
        let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
        let Some(NativeConfig::ClosedIssueSummary(cfg)) = loaded.action.native else {
            panic!("expected a closed-issue-summary config");
        };
        assert_eq!(cfg.custom_field, d.custom_field);
        assert_eq!(cfg.link_type, d.link_type);
    }

    #[test]
    fn common_keys_survive_the_form() {
        // `dedup_key`, `concurrency` and `claude` have form fields; a prefilled
        // save must carry their values over.
        let existing = "name: report\nkind: closed-issue-summary\nnative:\n  projects: [CLAUDE]\ndedup_key: key\nconcurrency:\n  max_parallel: 4\nclaude:\n  allowed_tools: Read\n";
        let loaded = crate::action::validate_str(existing, "<test>").unwrap();
        let form = action_to_closed_issue_summary_form(&loaded.action).unwrap();
        let yaml = closed_issue_summary_form_to_yaml(parsed(existing), &form).unwrap();
        let after = crate::action::validate_str(&yaml, "<test>").unwrap();
        assert_eq!(after.action.dedup_key, Some("key".to_string()));
        assert_eq!(after.action.concurrency.max_parallel, 4);
        assert_eq!(after.action.claude.allowed_tools, Some("Read".to_string()));
    }

    #[test]
    fn form_pairs_keep_repeated_keys_in_order() {
        let p = FormPairs::parse(b"parents=a&parents=b&enabled=on").unwrap();
        // `get` returns the FIRST posted value for a repeated key.
        assert_eq!(p.get("parents"), "a");
        assert!(p.checked("enabled"));
        assert!(!p.checked("native_enabled"));
    }

    #[test]
    fn unchecked_boxes_turn_the_toggles_off() {
        // A browser omits an unchecked box entirely, so an absent key must read
        // as false rather than falling back to the config default (true).
        let p = FormPairs::parse(b"name=report&projects=CLAUDE").unwrap();
        let f = ClosedIssueSummaryForm::from_pairs(&p);
        assert!(!f.common.enabled);
        assert!(!f.native_enabled);
        let yaml = closed_issue_summary_form_to_yaml(empty_base(), &f).unwrap();
        let loaded = crate::action::validate_str(&yaml, "<test>").unwrap();
        assert!(!loaded.action.enabled);
        let Some(NativeConfig::ClosedIssueSummary(cfg)) = loaded.action.native else {
            panic!("expected a closed-issue-summary config");
        };
        assert!(!cfg.enabled);
    }

    /// The structured editor renders the shared identity block, so
    /// it exposes the `link_template` field with its saved value.
    #[test]
    fn native_editor_renders_the_link_template_field() {
        let common = CommonForm {
            link_template: "https://youtrack.example.com/issue/{key}".to_string(),
            ..CommonForm::default()
        };
        let html = ClosedIssueSummaryTpl {
            version: "test",
            heading: "h".to_string(),
            post_url: "/p".to_string(),
            form: ClosedIssueSummaryForm {
                common,
                ..ClosedIssueSummaryForm::defaults()
            },
            error: None,
            name: None,
        }
        .render()
        .unwrap();
        assert!(html.contains("name=\"link_template\""), "{html}");
        assert!(
            html.contains("https://youtrack.example.com/issue/{key}"),
            "{html}"
        );
    }

    /// `link_template` is a `CommonForm` field, so a native editor
    /// can both set it and clear it (a blank box removes the key).
    #[test]
    fn link_template_round_trips_through_the_common_block() {
        let existing = "name: report\nkind: closed-issue-summary\nnative:\n  projects: [CLAUDE]\nlink_template: \"https://youtrack.example.com/issue/{key}\"\n";
        let loaded = crate::action::validate_str(existing, "<test>").unwrap();
        let form = action_to_closed_issue_summary_form(&loaded.action).unwrap();
        assert_eq!(
            form.common.link_template,
            "https://youtrack.example.com/issue/{key}"
        );

        // Set: the prefilled value survives the save.
        let yaml = closed_issue_summary_form_to_yaml(parsed(existing), &form).unwrap();
        let after = crate::action::validate_str(&yaml, "<test>").unwrap();
        assert_eq!(
            after.action.link_template.as_deref(),
            Some("https://youtrack.example.com/issue/{key}")
        );

        // Cleared: the key is removed rather than written as an empty string.
        let mut cleared = form.clone();
        cleared.common.link_template = String::new();
        let yaml = closed_issue_summary_form_to_yaml(parsed(existing), &cleared).unwrap();
        assert!(!yaml.contains("link_template"), "{yaml}");
        let after = crate::action::validate_str(&yaml, "<test>").unwrap();
        assert_eq!(after.action.link_template, None);
    }

    /// [`apply_common`] writes the whole `claude:` block, so a pinned
    /// `effort:` (including a level outside the documented set) survives verbatim.
    #[test]
    fn apply_common_writes_the_claude_block() {
        let common = CommonForm {
            claude_model: "opus".to_string(),
            claude_effort: "colossal".to_string(),
            ..CommonForm::default()
        };
        let mut map = serde_yaml::Mapping::new();
        apply_common(&mut map, &common).unwrap();
        let claude = map
            .get(serde_yaml::Value::from("claude"))
            .expect("claude block written");
        assert_eq!(
            claude.get("effort").and_then(|v| v.as_str()),
            Some("colossal")
        );
        assert_eq!(claude.get("model").and_then(|v| v.as_str()), Some("opus"));
    }

    #[test]
    fn schedule_and_output_round_trip_through_the_common_block() {
        let p = FormPairs::parse(
            b"name=report&enabled=on&schedule_kind=interval&schedule_spec=30m&output_file=a.jsonl\
              &limit_max_runs_per_day=50&workdir_base=%7E%2Fworkspace&projects=CLAUDE",
        )
        .unwrap();
        let f = ClosedIssueSummaryForm::from_pairs(&p);
        let yaml = closed_issue_summary_form_to_yaml(empty_base(), &f).unwrap();
        let a = crate::action::validate_str(&yaml, "<test>").unwrap().action;
        let sc = a.schedule.expect("schedule");
        assert_eq!(sc.kind, crate::action::ScheduleKind::Interval);
        assert_eq!(sc.spec, Some("30m".to_string()));
        assert_eq!(a.output.file, Some("a.jsonl".to_string()));
        assert_eq!(a.limits.max_runs_per_day, Some(50));
        assert_eq!(a.workdir_base, Some("~/workspace".to_string()));
    }

    /// The keys a `deny_unknown_fields` struct accepts, read from serde's own error.
    fn schema_keys<T: serde::de::DeserializeOwned>() -> Vec<String> {
        let err = serde_yaml::from_str::<T>("zz_probe: 1")
            .err()
            .expect("a probe key must be rejected")
            .to_string();
        let (_, expected) = err
            .split_once("expected")
            .unwrap_or_else(|| panic!("no key list in: {err}"));
        expected
            .split('`')
            .skip(1)
            .step_by(2)
            .map(str::to_string)
            .collect()
    }

    /// Every dotted key path the action schema accepts, derived from the config structs.
    fn schema_paths() -> Vec<String> {
        use crate::action::{
            Automerge, Dependencies, ForgejoTarget, GithubTarget, Privacy, PrivacyForge,
            PrivacyOverrides, PrivacyRepo, Schedule, Tags, YoutrackConfig, YoutrackSource,
            YoutrackStates,
        };
        let mut out = Vec::new();
        let mut add = |prefix: &str, keys: Vec<String>, nested: &[&str]| {
            for k in keys {
                if !nested.contains(&k.as_str()) {
                    out.push(format!("{prefix}{k}"));
                }
            }
        };
        add(
            "",
            schema_keys::<Action>(),
            &[
                "schedule",
                "claude",
                "output",
                "limits",
                "concurrency",
                "native",
            ],
        );
        add("schedule.", schema_keys::<Schedule>(), &[]);
        add("claude.", schema_keys::<ClaudeBlock>(), &[]);
        add("output.", schema_keys::<OutputBlock>(), &[]);
        add("limits.", schema_keys::<Limits>(), &[]);
        add("concurrency.", schema_keys::<Concurrency>(), &[]);
        add(
            "native.",
            schema_keys::<YoutrackConfig>(),
            &["youtrack", "forgejo", "github"],
        );
        add(
            "native.youtrack.",
            schema_keys::<YoutrackSource>(),
            &["states", "automerge", "dependencies", "tags", "privacy"],
        );
        add(
            "native.youtrack.states.",
            schema_keys::<YoutrackStates>(),
            &[],
        );
        add(
            "native.youtrack.automerge.",
            schema_keys::<Automerge>(),
            &[],
        );
        add(
            "native.youtrack.dependencies.",
            schema_keys::<Dependencies>(),
            &[],
        );
        add("native.youtrack.tags.", schema_keys::<Tags>(), &[]);
        add(
            "native.youtrack.privacy.",
            schema_keys::<Privacy>(),
            &["forge"],
        );
        add(
            "native.youtrack.privacy.forge.",
            schema_keys::<PrivacyForge>(),
            &["repo"],
        );
        add(
            "native.youtrack.privacy.forge.repo.",
            schema_keys::<PrivacyRepo>(),
            &["public", "private"],
        );
        for visibility in ["public", "private"] {
            add(
                &format!("native.youtrack.privacy.forge.repo.{visibility}."),
                schema_keys::<PrivacyOverrides>(),
                &[],
            );
        }
        add("native.forgejo.", schema_keys::<ForgejoTarget>(), &[]);
        add("native.github.", schema_keys::<GithubTarget>(), &[]);
        // The closed-issue-summary config lives under the same `native` key.
        add("native.", schema_keys::<ClosedIssueSummaryConfig>(), &[]);
        out
    }

    /// SPEC-4.3.81: the registry lists exactly the keys the schema accepts, so a key added to a
    /// config struct fails here until a field and a registry entry exist for it.
    #[test]
    fn registry_matches_the_schema_key_list() {
        let action_keys = schema_keys::<Action>();
        for k in PIPELINE_KEYS {
            assert!(
                action_keys.iter().any(|a| a == k),
                "`{k}` is not an action key any more; remove it from PIPELINE_KEYS"
            );
        }
        let mut schema: Vec<String> = schema_paths()
            .into_iter()
            .filter(|p| !PIPELINE_KEYS.contains(&p.as_str()))
            .collect();
        let mut owned: Vec<String> = COMMON_KEYS
            .iter()
            .chain(YOUTRACK_KEYS)
            .chain(CLOSED_ISSUE_KEYS)
            .map(|(path, _)| path.to_string())
            .collect();
        schema.sort();
        owned.sort();
        let missing: Vec<&String> = schema.iter().filter(|p| !owned.contains(p)).collect();
        let stale: Vec<&String> = owned.iter().filter(|p| !schema.contains(p)).collect();
        assert!(
            missing.is_empty() && stale.is_empty(),
            "schema keys with no registry entry: {missing:?}; registry entries the schema lacks: {stale:?}"
        );
    }

    /// SPEC-4.3.81: every registry entry with an input has that input in the rendered editor.
    #[test]
    fn closed_issue_editor_has_a_field_for_every_key() {
        let html = ClosedIssueSummaryTpl {
            version: "test",
            heading: "h".to_string(),
            post_url: "/p".to_string(),
            form: ClosedIssueSummaryForm::defaults(),
            error: None,
            name: None,
        }
        .render()
        .unwrap();
        for (path, field) in COMMON_KEYS.iter().chain(CLOSED_ISSUE_KEYS) {
            if field.is_empty() {
                continue;
            }
            assert!(
                html.contains(&format!("name=\"{field}\"")),
                "no field `{field}` for `{path}` in the closed-issue-summary editor"
            );
        }
    }

    /// SPEC-4.3.81: the same check for the YouTrack editor.
    #[test]
    fn youtrack_editor_has_a_field_for_every_key() {
        let html = crate::web::YoutrackEditorTpl {
            version: "test",
            heading: "h".to_string(),
            post_url: "/p".to_string(),
            form: crate::web::youtrack_form_defaults(),
            secrets: Vec::new(),
            error: None,
            name: None,
            prompt_source: "builtin:default".to_string(),
            prompt_preset: "default",
        }
        .render()
        .unwrap();
        for (path, field) in COMMON_KEYS.iter().chain(YOUTRACK_KEYS) {
            if field.is_empty() {
                continue;
            }
            assert!(
                html.contains(&format!("name=\"{field}\"")),
                "no field `{field}` for `{path}` in the youtrack editor"
            );
        }
    }

    #[test]
    fn unrepresentable_names_the_first_key_with_no_field() {
        let yaml = "name: x\nkind: youtrack\nnative:\n  youtrack:\n    states:\n      queued: Q\n    bogus: 1\n";
        assert_eq!(
            unrepresentable(yaml).as_deref(),
            Some("native.youtrack.bogus")
        );
        let yaml = "name: x\nkind: closed-issue-summary\nnative:\n  window_days: 3\n  bogus: 1\n";
        assert_eq!(unrepresentable(yaml).as_deref(), Some("native.bogus"));
    }

    #[test]
    fn unrepresentable_accepts_owned_keys_and_ignores_the_pipeline() {
        let yaml = "name: x\nkind: youtrack\nenv:\n  A: b\nfilter: {nu: \"true\"}\nnative:\n  youtrack:\n    privacy:\n      forge:\n        repo:\n          public:\n            include_ac: true\nclaude: {}\n";
        assert_eq!(unrepresentable(yaml), None);
    }

    /// SPEC-4.3.83: no shipped native action holds a key its editor cannot show.
    #[test]
    fn shipped_native_actions_are_fully_representable() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/actions");
        let mut seen = 0;
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) != Some("yml") {
                continue;
            }
            let raw = std::fs::read_to_string(&path).unwrap();
            let loaded = crate::action::validate_str(&raw, &path.display().to_string()).unwrap();
            if loaded.action.native.is_none() {
                continue;
            }
            seen += 1;
            assert_eq!(unrepresentable(&raw), None, "{}", path.display());
        }
        assert!(seen > 0, "no shipped native action found under {dir}");
    }
}
