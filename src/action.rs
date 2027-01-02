//! Action YAML loader.
//!
//! Schema mirrors `actions/SCHEMA.md`. Each script-bearing field holds opaque
//! code plus an optional interpreter; the runner shells out to that interpreter
//! (default `nu`) to execute it (see `crate::snippet`).
//!
//! Implements SPEC-3.1.1 through SPEC-3.1.12 (action file discovery, kinds, schedule, limits), with
//! the YouTrack- and closed-issue-summary-specific config types also citing
//! SPEC-3.3.1 through SPEC-3.3.25 / SPEC-3.4.1 where they carry that action's own schema. A type-level
//! citation covers its own accessor methods unless one is annotated
//! separately.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::error::{Error, Result};

/// A script-bearing field (`input.command`, `filter`, each `pre`, `prompt`,
/// each `post`). Accepted in two forms:
///
/// - a plain YAML string (implicit `shell: nu`) for back-compat, or
/// - a `{run: <code>, shell: <interpreter>}` mapping, following Docker
///   Compose's `run` / `shell` convention.
///
/// `shell` defaults to `nu` when omitted. The interpreter is a bare binary
/// name resolved on `PATH` (no arguments).
///
/// SPEC-3.1.1 through SPEC-3.1.12: "each script is a plain string or `{run, shell}`, with `nu` as
/// the default interpreter".
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Script {
    /// Plain string form: code with the default `nu` interpreter.
    Plain(String),
    /// Explicit mapping form: code plus an optional interpreter.
    Mapping {
        run: String,
        #[serde(default)]
        shell: Option<String>,
    },
}

impl Script {
    /// The code to execute.
    pub fn code(&self) -> &str {
        match self {
            Script::Plain(s) => s,
            Script::Mapping { run, .. } => run,
        }
    }

    /// The declared interpreter, or `None` to use the runner's default (`nu`).
    pub fn shell(&self) -> Option<&str> {
        match self {
            Script::Plain(_) => None,
            Script::Mapping { shell, .. } => shell.as_deref(),
        }
    }
}

impl From<String> for Script {
    fn from(s: String) -> Self {
        Script::Plain(s)
    }
}

impl From<&str> for Script {
    fn from(s: &str) -> Self {
        Script::Plain(s.to_string())
    }
}

/// How an action is executed (dispatch discriminator).
///
/// `scripted` (the default, kept for back-compat) runs the generic nu-snippet
/// pipeline `input.command` -> `filter` -> `pre` -> `prompt` -> `claude` ->
/// `post`. It is **deprecated**: new actions should prefer a native kind once
/// one exists for their source. Native kinds (currently only `youtrack`) route
/// to a built-in Rust handler and supply a typed [`NativeConfig`] under
/// `native` instead of the script-bearing fields.
///
/// SPEC-3.1.1 through SPEC-3.1.12: "Action kinds: `scripted` (default), `youtrack`,
/// `closed-issue-summary`. A native kind requires a matching `native` block."
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionKind {
    /// Generic nu-snippet pipeline (deprecated). Default for back-compat.
    #[default]
    Scripted,
    /// Built-in YouTrack handler. Config lives in `native` as
    /// [`NativeConfig::Youtrack`].
    Youtrack,
    /// Built-in cross-project closed-issue reporter: counts and
    /// lists every issue closed in a rolling window across a configured project
    /// list, files the summary as a new issue, and hangs it off a nominated
    /// parent as a subtask. Config lives in `native` as
    /// [`NativeConfig::ClosedIssueSummary`].
    #[serde(rename = "closed-issue-summary")]
    ClosedIssueSummary,
}

impl ActionKind {
    /// Every kind, in the order the web UI's new-action picker lists them.
    /// `scripted` last: it is deprecated and raw-YAML only.
    pub const ALL: [ActionKind; 3] = [
        ActionKind::Youtrack,
        ActionKind::ClosedIssueSummary,
        ActionKind::Scripted,
    ];

    /// True for any kind routed to a built-in Rust handler (everything but
    /// `scripted`).
    pub fn is_native(self) -> bool {
        !matches!(self, ActionKind::Scripted)
    }

    /// Lowercase wire name, matching the serde `snake_case` rename.
    pub fn as_str(self) -> &'static str {
        match self {
            ActionKind::Scripted => "scripted",
            ActionKind::Youtrack => "youtrack",
            ActionKind::ClosedIssueSummary => "closed-issue-summary",
        }
    }
}

/// Typed configuration for a native (non-scripted) action: one variant per
/// native [`ActionKind`], supplied under the action's `native:` key. Required
/// when `kind` names a native handler, and its variant must match `kind`.
///
/// `#[serde(untagged)]`: the action's top-level `kind` is the discriminator, so
/// `native:` holds the variant's fields directly (e.g. the `youtrack` blocks
/// under `native:`) rather than re-tagging the variant in YAML.
///
/// SPEC-3.1.1 through SPEC-3.1.12: "A native kind requires a matching `native` block."
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum NativeConfig {
    /// YouTrack built-in handler config. Boxed: adding the optional
    /// `prompt` override grew this variant past the other, so the box keeps the
    /// enum's variants size-balanced (`clippy::large_enum_variant`). `Box<T>` is
    /// serde- and `PartialEq`-transparent, and field access auto-derefs.
    Youtrack(Box<YoutrackConfig>),
    /// Cross-project closed-issue reporter config. Listed LAST, so
    /// the untagged probe reaches it only after the Youtrack variant has
    /// rejected the block; its `projects` / `window_days` keys are unknown to
    /// it, so a reporting config can never be mis-parsed as one.
    /// Boxed to keep the enum's variants size-balanced
    /// (`clippy::large_enum_variant`), matching the other native variant.
    ClosedIssueSummary(Box<ClosedIssueSummaryConfig>),
}

impl NativeConfig {
    /// The [`ActionKind`] this config variant corresponds to.
    pub fn kind(&self) -> ActionKind {
        match self {
            NativeConfig::Youtrack(_) => ActionKind::Youtrack,
            NativeConfig::ClosedIssueSummary(_) => ActionKind::ClosedIssueSummary,
        }
    }

    /// Where the agent prompt comes from; `None` for `closed-issue-summary`,
    /// which starts no agent session.
    pub fn prompt_source(&self) -> Option<PromptSource> {
        match self {
            NativeConfig::Youtrack(cfg) => Some(cfg.youtrack.prompt_source()),
            NativeConfig::ClosedIssueSummary(_) => None,
        }
    }
}

/// Config for the native YouTrack handler. Supplied under the action's
/// `native:` key when `kind: youtrack`.
///
/// The generic blocks (`workdir_base`, `link_template`, `limits`, `schedule`,
/// `claude`, `output`) stay on [`Action`]; only the YouTrack- and Forge-specific
/// settings live here. Every field defaults, so a bare `native: {}` validates
/// and resolves to the same behavior the scripted action had.
///
/// Credentials are referenced by name (`token_ref`), not embedded: see
/// [`crate::secrets`]. When neither block sets a `token_ref` the
/// CLIs use host auth, exactly as the scripted action did.
///
/// SPEC-3.3.1 through SPEC-3.3.25 / SPEC-3.3.8 through SPEC-3.3.19: schema backing the YouTrack action's gather,
/// pre/finalize and forge-target requirements.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct YoutrackConfig {
    /// YouTrack source: where jobs come from and how their state is tracked.
    pub youtrack: YoutrackSource,
    /// Forgejo target: where the runner opens PRs from the agent's commits.
    pub forgejo: ForgejoTarget,
    /// GitHub target: where the runner opens PRs when a job's repo
    /// resolves to a GitHub host. All fields default, so existing actions are
    /// unchanged; routing is automatic by the resolved `repo_host`. Skipped on
    /// serialize when fully default (the default `mcp_endpoint` is a non-empty
    /// string, so unlike `forgejo` it would not otherwise prune away) so saving
    /// a Forgejo-only action through the web form writes no `github` block.
    #[serde(skip_serializing_if = "GithubTarget::is_default")]
    pub github: GithubTarget,
}

/// YouTrack-side settings for the native handler.
///
/// SPEC-3.3.1 through SPEC-3.3.25: gather query, custom field, states, prompt source and
/// write-projects.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct YoutrackSource {
    /// YouTrack base URL. `None` uses the host-configured `yt` CLI default; it
    /// is required when `token_ref` is set, since the injected `yt` config needs
    /// a `url`.
    pub base_url: Option<String>,
    /// Name of the encrypted secret holding the YouTrack API token.
    /// `None` uses host `yt` auth. The raw token is never stored here; it is
    /// resolved from the [`crate::secrets`] store and injected at run time.
    pub token_ref: Option<String>,
    /// Issue query selecting the jobs this action picks up. May contain the
    /// literal placeholder `{{audit_project}}`, substituted with
    /// `audit_project` by [`YoutrackSource::resolved_query`] so the shipped
    /// audit/worker partition derives from one field instead of a literal
    /// project key baked into two independent query strings.
    pub query: String,
    /// Custom field holding the AI Agent state machine.
    pub custom_field: String,
    /// Short name of the audit project, substituted into `query` wherever it
    /// contains the `{{audit_project}}` placeholder. Defaults to `AUDIT`, the
    /// project key the shipped `audit-run.yml` / `youtrack.yml` partition
    /// used as a literal.
    #[serde(skip_serializing_if = "is_default_audit_project")]
    pub audit_project: String,
    /// Type that identifies a per-target audit run in the `audit` prompt
    /// preset's S1 step, rendered as `{{audit_target_type}}`. Defaults to
    /// `Epic`, the type `src/native/audit_prompt.rs` S1 checked before this
    /// field existed. A deployment that reserves `Epic` for reporting sets
    /// this to `Story` instead; the daily parent run's `Type: Task` check is
    /// unaffected. Omitted on serialize when `Epic`.
    #[serde(skip_serializing_if = "is_default_audit_target_type")]
    pub audit_target_type: String,
    /// Labels of the AI Agent / State machine the handler drives.
    pub states: YoutrackStates,
    /// Full-replacement prompt override. Resolution order: this text, else the
    /// `prompt_preset` built-in; both render the `{{...}}` placeholders in `actions/SCHEMA.md`.
    pub prompt: Option<String>,
    /// Built-in prompt used when `prompt` is unset. Compiled into the binary, so
    /// an image upgrade updates it; omitted on serialize when `default`.
    #[serde(skip_serializing_if = "PromptPreset::is_default")]
    pub prompt_preset: PromptPreset,
    /// Projects the agent may create issues in, rendered into the
    /// prompt as `{{write_projects}}`. Empty (the default) resolves to the
    /// triggering issue's own project, so filing a deferred item needs no
    /// site-specific configuration and none is baked into the binary.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub write_projects: Vec<String>,
    /// Optional CI-gated automerge of the opened PR. Disabled by
    /// default, so finalize stops at Code Review exactly as before; when enabled
    /// the runner waits for the PR's checks to go green and merges it.
    #[serde(skip_serializing_if = "Automerge::is_default")]
    pub automerge: Automerge,
    /// Optional Assignee to set on the issue during pickup. A literal
    /// `yt` assignee argument (a login, `me`, or `unassigned`). `None` (the
    /// default) leaves the Assignee untouched, exactly as before.
    pub assignee: Option<String>,
    /// Pre-clone dependency gate: skip a queued issue whose blockers
    /// are still open, leaving it Queued so it auto-resumes when they clear.
    /// Enabled by default; `enabled: false` makes the gate a no-op.
    #[serde(skip_serializing_if = "Dependencies::is_default")]
    pub dependencies: Dependencies,
    /// Tags written alongside an AI Agent value. Today just the `Needs-Info`
    /// tag added when the agent parks an issue via
    /// `.claude-run-needs-review`.
    #[serde(skip_serializing_if = "Tags::is_default")]
    pub tags: Tags,
    /// Install the repo's own git hooks, via the configured install-hooks
    /// command (`SPEC-3.3.33`), on the fresh clone during `run_pre`. Enabled
    /// by default; `false` skips the install so the agent's commits are only
    /// checked by the `SPEC-3.3.20` through `SPEC-3.3.25` verification gate
    /// and CI, which still run unconditionally.
    #[serde(skip_serializing_if = "is_true")]
    pub install_hooks: bool,
    /// SPEC-3.3.33: name of the environment variable holding the repository's
    /// check command, used by the verification gate (`SPEC-3.3.20` through `SPEC-3.3.25`), the
    /// base-branch comparison (`SPEC-3.3.22`) and the prompt. When unset the runner
    /// reads `CLAUDE_RUN_CHECK_COMMAND` instead. Neither has a default value;
    /// a command with no variable set is disabled (`SPEC-3.3.34`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check_command_env: Option<String>,
    /// SPEC-3.3.33: name of the environment variable holding the repository's
    /// install-hooks command (`SPEC-3.3.4`). When unset the runner reads
    /// `CLAUDE_RUN_INSTALL_HOOKS_COMMAND` instead. Neither has a default
    /// value; a command with no variable set is disabled (`SPEC-3.3.34`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub install_hooks_command_env: Option<String>,
    /// SPEC-3.3.6: what a run may write into the target repository's public text,
    /// per repository visibility (`privacy.forge.repo.{public,private}`).
    #[serde(skip_serializing_if = "Privacy::is_default")]
    pub privacy: Privacy,
    /// SPEC-3.3.27: the visibility the run resolved for its target repository.
    /// Runtime only, never read from or written to YAML. An unresolved source
    /// (a test or the editor) reads as private; the per-job pipeline always
    /// resolves it before a prompt is built.
    #[serde(skip)]
    pub repo_visibility: RepoVisibility,
}

impl Default for YoutrackSource {
    fn default() -> Self {
        Self {
            base_url: None,
            token_ref: None,
            query: default_query(),
            custom_field: default_custom_field(),
            audit_project: default_audit_project(),
            audit_target_type: default_audit_target_type(),
            states: YoutrackStates::default(),
            prompt: None,
            prompt_preset: PromptPreset::default(),
            write_projects: Vec::new(),
            automerge: Automerge::default(),
            assignee: None,
            dependencies: Dependencies::default(),
            tags: Tags::default(),
            install_hooks: true,
            check_command_env: None,
            install_hooks_command_env: None,
            privacy: Privacy::default(),
            repo_visibility: RepoVisibility::default(),
        }
    }
}

/// True when `b` is `true`; used as `skip_serializing_if` for a bool field
/// whose default is `true`, so an untouched `install_hooks` is omitted on
/// serialize the same way `automerge` / `dependencies` are when default.
fn is_true(b: &bool) -> bool {
    *b
}

/// SPEC-3.3.33: the environment variable the check command is read from when
/// `check_command_env` is unset.
pub const CHECK_COMMAND_DEFAULT_ENV: &str = "CLAUDE_RUN_CHECK_COMMAND";

/// SPEC-3.3.33: the environment variable the install-hooks command is read
/// from when `install_hooks_command_env` is unset.
pub const INSTALL_HOOKS_COMMAND_DEFAULT_ENV: &str = "CLAUDE_RUN_INSTALL_HOOKS_COMMAND";

/// SPEC-3.3.33 through SPEC-3.3.35: a youtrack action's check command and
/// install-hooks command each resolve to one of these against their `*_env`
/// key and the matching default variable (`CHECK_COMMAND_DEFAULT_ENV` /
/// `INSTALL_HOOKS_COMMAND_DEFAULT_ENV`). The runner never names a
/// repository-specific program itself (`SPEC-3.3.32`): the whole command
/// line comes from the resolved environment variable, split with POSIX
/// shell-word rules, and run with no shell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedCommand {
    /// Neither a named `*_env` key nor the default variable is set
    /// (`SPEC-3.3.34`): the command is disabled.
    Disabled,
    /// The resolved command line, split into POSIX shell words (`words[0]`
    /// is the program, run directly with no shell), and the variable it came
    /// from, so a spawn failure can still name the variable (`SPEC-3.3.35`).
    Command { var: String, words: Vec<String> },
    /// SPEC-3.3.35: a `*_env` key names a variable that is unset. An
    /// incomplete configuration at run time; not fatal at daemon start,
    /// since the variable may simply not apply to this host yet.
    UnsetVar { var: String },
    /// SPEC-3.3.34: the variable that would be used (named or default) is
    /// set but empty or fails POSIX shell-word splitting. Fatal at daemon
    /// start; an incomplete configuration if ever reached at run time.
    Invalid { var: String, reason: String },
}

impl ResolvedCommand {
    /// Resolve `env_key` (the action's `check_command_env` /
    /// `install_hooks_command_env`, when set) against `default_var`, reading
    /// through `lookup` rather than `std::env::var` directly so tests need no
    /// process-global env mutation.
    pub fn resolve(
        env_key: Option<&str>,
        default_var: &str,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Self {
        let var = env_key.unwrap_or(default_var);
        match lookup(var) {
            None => {
                if env_key.is_some() {
                    ResolvedCommand::UnsetVar {
                        var: var.to_string(),
                    }
                } else {
                    ResolvedCommand::Disabled
                }
            }
            Some(raw) => {
                if raw.trim().is_empty() {
                    return ResolvedCommand::Invalid {
                        var: var.to_string(),
                        reason: "is empty".to_string(),
                    };
                }
                match shlex::split(&raw) {
                    Some(words) if !words.is_empty() => ResolvedCommand::Command {
                        var: var.to_string(),
                        words,
                    },
                    _ => ResolvedCommand::Invalid {
                        var: var.to_string(),
                        reason: "could not be split into shell words".to_string(),
                    },
                }
            }
        }
    }

    /// Human-readable text for the resolved command line, used in prompts,
    /// log lines and comments. `None` when there is no command to show
    /// (`Disabled`, `UnsetVar`, `Invalid`).
    pub fn display(&self) -> Option<String> {
        match self {
            ResolvedCommand::Command { words, .. } => Some(
                shlex::try_join(words.iter().map(String::as_str))
                    .unwrap_or_else(|_| words.join(" ")),
            ),
            _ => None,
        }
    }

    /// SPEC-3.3.35: the "Incomplete configuration: ..." cause for a command
    /// that could not even start, naming the variable and (when known) the
    /// program and the operating-system reason. `field` is the `*_env` key
    /// name (`check_command_env` / `install_hooks_command_env`), used only
    /// when `self` is `UnsetVar` (a named key points at nothing); every other
    /// case names the variable that was actually used instead, matching
    /// `SPEC-3.3.35`'s own example. Returns `None` for `Disabled`.
    pub fn incomplete_configuration_cause(
        &self,
        field: &str,
        spawn_error: Option<&std::io::Error>,
    ) -> Option<String> {
        match self {
            ResolvedCommand::Disabled => None,
            ResolvedCommand::UnsetVar { var } => Some(format!(
                "Incomplete configuration: `{field}` names `{var}`, which is unset."
            )),
            ResolvedCommand::Invalid { var, reason } => {
                Some(format!("Incomplete configuration: `{var}` {reason}."))
            }
            ResolvedCommand::Command { var, words } => {
                let err = spawn_error?;
                let program = words.first().map(String::as_str).unwrap_or("");
                let cause = match err.kind() {
                    std::io::ErrorKind::NotFound => "was not found".to_string(),
                    std::io::ErrorKind::PermissionDenied => {
                        "could not be run (permission denied)".to_string()
                    }
                    _ => format!("could not be run (invalid format: {err})"),
                };
                Some(format!(
                    "Incomplete configuration: `{var}` runs `{program}`, which {cause}."
                ))
            }
        }
    }
}

impl YoutrackSource {
    /// SPEC-3.3.33: resolve the check command used by the verification gate,
    /// the base-branch comparison and the prompt's `{{check_command}}`.
    pub fn resolve_check_command(
        &self,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> ResolvedCommand {
        ResolvedCommand::resolve(
            self.check_command_env.as_deref(),
            CHECK_COMMAND_DEFAULT_ENV,
            lookup,
        )
    }

    /// SPEC-3.3.33: resolve the install-hooks command run on a fresh clone.
    pub fn resolve_install_hooks_command(
        &self,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> ResolvedCommand {
        ResolvedCommand::resolve(
            self.install_hooks_command_env.as_deref(),
            INSTALL_HOOKS_COMMAND_DEFAULT_ENV,
            lookup,
        )
    }

    /// Where this action's agent prompt comes from: the YAML override when set,
    /// otherwise the built-in preset.
    pub fn prompt_source(&self) -> PromptSource {
        match self.prompt {
            Some(_) => PromptSource::Override,
            None => PromptSource::Builtin(self.prompt_preset),
        }
    }

    /// `query` with every `{{audit_project}}` placeholder substituted by
    /// `audit_project`. This is what the handler sends to `yt list`;
    /// `query` itself keeps the placeholder on disk so editing
    /// `audit_project` alone re-derives both the audit and worker queries
    /// without hand-editing either query string.
    ///
    /// SPEC-3.3.1 through SPEC-3.3.25: "query the tracker with `native.youtrack.query` ... with the
    /// placeholder `{{audit_project}}` replaced by `audit_project`".
    pub fn resolved_query(&self) -> String {
        self.query.replace("{{audit_project}}", &self.audit_project)
    }
}

/// Built-in agent prompt a `kind: youtrack` action uses when it sets no
/// `prompt` override. The text lives in the binary, not in the action YAML.
///
/// SPEC-3.3.8 through SPEC-3.3.19: "Prompt: `prompt` overrides; otherwise `prompt_preset` is
/// `default` or `audit`."
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PromptPreset {
    /// The engineering prompt ([`crate::native::youtrack::default_youtrack_prompt`]).
    #[default]
    Default,
    /// The scheduled-audit prompt ([`crate::native::audit_prompt::default_audit_prompt`]).
    Audit,
}

impl PromptPreset {
    /// Every preset, in the order error messages list them.
    pub const ALL: [PromptPreset; 2] = [PromptPreset::Default, PromptPreset::Audit];

    /// Lowercase wire name, matching the serde rename.
    pub fn as_str(self) -> &'static str {
        match self {
            PromptPreset::Default => "default",
            PromptPreset::Audit => "audit",
        }
    }

    /// True for [`PromptPreset::Default`]; drives `skip_serializing_if`.
    pub fn is_default(&self) -> bool {
        *self == PromptPreset::Default
    }
}

/// Provenance of an action's agent prompt, shown by `claude-run action show`
/// and the web editor so an operator can tell a YAML override from a preset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptSource {
    /// `native.youtrack.prompt` is set and fully replaces the preset.
    Override,
    /// No override: the named built-in preset is used.
    Builtin(PromptPreset),
}

impl std::fmt::Display for PromptSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PromptSource::Override => f.write_str("override"),
            PromptSource::Builtin(p) => write!(f, "builtin:{}", p.as_str()),
        }
    }
}

/// Pre-clone dependency gate settings. Before the clone and the
/// `claude --print` invocation, a queued issue with any unmet dependency link is
/// left Queued (no transition to Working), consumes no attempt, and posts a
/// blocker comment (idempotently). Blocking is by direction-resolved link `verb`
/// The defaults block `depends on` (Depend INWARD, an open blocker) and
/// `parent for` (Subtask OUTWARD, an open child), never `is required for` /
/// `subtask of`.
///
/// SPEC-3.3.1 through SPEC-3.3.25: "the dependency gate must pass. The dependency gate blocks on
/// open issues linked by the configured verbs ..., leaves the issue queued,
/// comments the blockers once, and re-evaluates after `recheck_timeout`."
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Dependencies {
    /// Master switch. `true` (the default) runs the gate; `false` makes it a
    /// no-op and pickup proceeds exactly as before.
    pub enabled: bool,
    /// Backoff (humantime, e.g. `5m`) before a blocked issue is re-evaluated.
    /// While the window is open the issue stays Queued with no `yt` read and no
    /// comment, so repeated polls do not spam the issue.
    pub recheck_timeout: String,
    /// Direction-resolved link verbs that block. A queued issue is blocked when
    /// it has any link whose `verb` is listed here and whose target is
    /// unresolved.
    pub block_on: Vec<String>,
    /// `false` ignores links to issues in other projects: an audit
    /// Epic must not wait on the product-project findings it filed as subtasks.
    pub block_cross_project: bool,
    /// SPEC-3.3.2: `true` treats an open blocker whose custom field holds this
    /// action's needs-review or failed value as settled, so a parked blocker
    /// no longer holds the issue Queued; the run is told which blockers were
    /// parked so it can report them. `false` (the default) keeps the strict
    /// gate. The shipped `audit-run` action sets it, so a daily parent run is
    /// not held forever by a parked per-target subtask.
    pub settle_parked: bool,
}

impl Default for Dependencies {
    fn default() -> Self {
        Self {
            enabled: true,
            recheck_timeout: default_recheck_timeout(),
            block_on: default_block_on(),
            block_cross_project: true,
            settle_parked: false,
        }
    }
}

impl Dependencies {
    /// True when every field is at its default. Used to skip serializing an
    /// untouched `dependencies` block so existing action YAML stays unchanged.
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

fn default_recheck_timeout() -> String {
    "5m".to_string()
}

fn default_block_on() -> Vec<String> {
    vec!["depends on".to_string(), "parent for".to_string()]
}

/// SPEC-3.3.27: the target repository's visibility as the run resolved it.
/// `Unknown` is a failed check and uses the `public` block.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RepoVisibility {
    Public,
    #[default]
    Private,
    Unknown,
}

/// SPEC-3.3.6: the three privacy options of one visibility block, resolved
/// against that block's defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrivacyBlock {
    pub remove_private_references: bool,
    pub include_system_references: bool,
    pub include_ac: bool,
}

impl PrivacyBlock {
    /// SPEC-3.3.6 defaults for a public (or unknown) repository.
    pub const PUBLIC_DEFAULTS: Self = Self {
        remove_private_references: true,
        include_system_references: false,
        include_ac: false,
    };
    /// SPEC-3.3.6 defaults for a private repository.
    pub const PRIVATE_DEFAULTS: Self = Self {
        remove_private_references: false,
        include_system_references: true,
        include_ac: true,
    };
}

/// One visibility block as written in YAML: only the keys the operator set,
/// so a partial block keeps that block's own SPEC-3.3.6 defaults.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivacyOverrides {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remove_private_references: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_system_references: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_ac: Option<bool>,
}

impl PrivacyOverrides {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// The block's effective values: each set key wins, the rest come from `base`.
    pub fn resolve(&self, base: PrivacyBlock) -> PrivacyBlock {
        PrivacyBlock {
            remove_private_references: self
                .remove_private_references
                .unwrap_or(base.remove_private_references),
            include_system_references: self
                .include_system_references
                .unwrap_or(base.include_system_references),
            include_ac: self.include_ac.unwrap_or(base.include_ac),
        }
    }
}

/// SPEC-3.3.6: the `public` and `private` blocks.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivacyRepo {
    #[serde(skip_serializing_if = "PrivacyOverrides::is_default")]
    pub public: PrivacyOverrides,
    #[serde(skip_serializing_if = "PrivacyOverrides::is_default")]
    pub private: PrivacyOverrides,
}

impl PrivacyRepo {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// SPEC-3.3.6: `privacy.forge`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivacyForge {
    #[serde(skip_serializing_if = "PrivacyRepo::is_default")]
    pub repo: PrivacyRepo,
}

impl PrivacyForge {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// SPEC-3.3.6: the `privacy` block of `native.youtrack`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Privacy {
    #[serde(skip_serializing_if = "PrivacyForge::is_default")]
    pub forge: PrivacyForge,
}

impl Privacy {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// SPEC-3.3.27: the block a run uses for `visibility`. A public or unknown
    /// repository uses `public`, a private one `private`.
    pub fn block(&self, visibility: RepoVisibility) -> PrivacyBlock {
        match visibility {
            RepoVisibility::Private => self
                .forge
                .repo
                .private
                .resolve(PrivacyBlock::PRIVATE_DEFAULTS),
            RepoVisibility::Public | RepoVisibility::Unknown => self
                .forge
                .repo
                .public
                .resolve(PrivacyBlock::PUBLIC_DEFAULTS),
        }
    }
}

impl YoutrackSource {
    /// SPEC-3.3.6 and SPEC-3.3.27: the privacy block this run's resolved visibility selects.
    pub fn privacy_block(&self) -> PrivacyBlock {
        self.privacy.block(self.repo_visibility)
    }
}

/// Tag names written alongside an AI Agent value.
///
/// SPEC-3.3.1 through SPEC-3.3.25: "field set to needs-review, no PR, `Needs-Info` tag added (name
/// configurable under `tags.needs_info`)".
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Tags {
    /// Tag added when the agent parks an issue via
    /// `.claude-run-needs-review`, alongside the `Needs Review` AI Agent
    /// value. An empty value disables the tag write; the attempt-cap park and
    /// the in-run claude timeout/cancel park (which also set `Needs Review`)
    /// never write this tag. The pre-pickup estimate-over-timeout park
    /// (`SPEC-3.12.8`) does write it: that park names a decision (split
    /// the issue or raise the limit), same as the marker path.
    pub needs_info: String,
}

impl Default for Tags {
    fn default() -> Self {
        Self {
            needs_info: "Needs-Info".to_string(),
        }
    }
}

impl Tags {
    /// True when every field is at its default. Used to skip serializing an
    /// untouched `tags` block so existing action YAML stays unchanged.
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Opt-in, CI-gated automerge of the PR the runner opens after a successful
/// native YouTrack run. Finalize no longer waits for
/// the PR's checks itself; when `enabled`, a `success`/`recover` Action-run
/// webhook event on the recorded agent PR is what triggers the check, and on
/// green (with an up-to-date branch) merges the PR as a merge-commit and
/// advances the issue to Done. Disabled by default, leaving the existing
/// stop-at-Code-Review behavior unchanged.
///
/// SPEC-3.3.8 through SPEC-3.3.19: "Optional `automerge` (default off): ... A reconciler every 300
/// seconds and action-success webhooks drive the same decision for recorded
/// agent PRs."
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Automerge {
    /// Master switch. `false` (the default) keeps finalize stopping at Code
    /// Review with no CI wait and no merge.
    pub enabled: bool,
    /// Deprecated. The runner no longer polls, so this is parsed
    /// (existing action files keep loading) but otherwise ignored; setting it
    /// away from its default logs one deprecation warning at load.
    pub wait_seconds: u64,
    /// Deprecated, same as `wait_seconds`.
    pub check_interval_seconds: u64,
    /// The most `finalize` waits for its single PR status read
    /// before deciding whether a successful run's PR is already green and
    /// can merge in the same tick. A read that has not answered by then
    /// falls back to Code Review, leaving the merge to the webhook and the
    /// reconciler. `0` skips the finalize-time merge entirely.
    pub finalize_status_timeout_secs: u64,
    /// Whether a green, mergeable PR must have an up-to-date base branch
    /// before it is automerged. `MatchForge` (the default) follows the
    /// forge's own branch-protection rule for the PR's base branch;
    /// `Require` always brings a behind-base branch current first (the
    /// historical behavior); `DontRequire` merges a behind-base PR directly
    /// and never calls [`crate::provider::Forge::update_pr_branch`]. Applied
    /// identically by the webhook/reconciler decision in
    /// `apply_automerge_decision` and by the finalize-time merge condition in
    /// `src/native/youtrack.rs`.
    pub branch_up_to_date: BranchUpToDate,
}

/// [`Automerge::branch_up_to_date`]'s setting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchUpToDate {
    /// Follow the forge's own branch-protection rule for the PR's base
    /// branch. On Forgejo this reads `block_on_outdated_branch` off the
    /// matching branch-protection rule; on GitHub, where that rule is not
    /// readable through `gh`, this behaves as [`BranchUpToDate::DontRequire`].
    #[default]
    MatchForge,
    /// Always require the branch to be up to date before merging: update a
    /// behind-base branch and wait for the next green run, the behavior this
    /// setting replaces when absent.
    Require,
    /// Never require the branch to be up to date: merge a green, mergeable,
    /// behind-base PR directly.
    DontRequire,
}

impl BranchUpToDate {
    /// The snake_case wire / web-form value, matching the serde
    /// `rename_all` encoding.
    pub fn as_str(&self) -> &'static str {
        match self {
            BranchUpToDate::MatchForge => "match_forge",
            BranchUpToDate::Require => "require",
            BranchUpToDate::DontRequire => "dont_require",
        }
    }

    /// Parse a web-form value. An empty or unrecognized value falls back to
    /// the default ([`BranchUpToDate::MatchForge`]).
    pub fn from_form_value(s: &str) -> Self {
        match s {
            "require" => BranchUpToDate::Require,
            "dont_require" => BranchUpToDate::DontRequire,
            _ => BranchUpToDate::MatchForge,
        }
    }
}

/// [`Automerge::finalize_status_timeout_secs`]'s default.
pub const DEFAULT_FINALIZE_STATUS_TIMEOUT_SECS: u64 = 10;

impl Default for Automerge {
    fn default() -> Self {
        Self {
            enabled: false,
            wait_seconds: 1800,
            check_interval_seconds: 30,
            finalize_status_timeout_secs: DEFAULT_FINALIZE_STATUS_TIMEOUT_SECS,
            branch_up_to_date: BranchUpToDate::default(),
        }
    }
}

impl Automerge {
    /// True when every field is at its default. Used to skip serializing an
    /// untouched `automerge` block so existing action YAML stays unchanged.
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

fn default_query() -> String {
    "-Resolved AI Agent: Queued".to_string()
}

fn default_custom_field() -> String {
    "AI Agent".to_string()
}

fn default_audit_project() -> String {
    "AUDIT".to_string()
}

fn is_default_audit_project(v: &str) -> bool {
    v == default_audit_project()
}

fn default_audit_target_type() -> String {
    "Epic".to_string()
}

fn is_default_audit_target_type(v: &str) -> bool {
    v == default_audit_target_type()
}

/// The AI Agent (and standard `State`) values the handler reads and writes.
/// Defaults match the merged scripted action's hardcoded labels.
///
/// SPEC-3.3.1 through SPEC-3.3.25: the queued/working/code-review/needs-review/failed/done/no-code
/// labels this section's finalize-path bullets name by role, not by literal
/// string.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct YoutrackStates {
    /// AI Agent value an issue must hold to be picked up.
    pub queued: String,
    /// AI Agent value set while claude runs.
    pub working: String,
    /// AI Agent value set after a PR opens (awaiting human review).
    pub code_review: String,
    /// AI Agent value set when the agent parks the job pending human input.
    pub needs_review: String,
    /// AI Agent value set on a hard failure.
    pub failed: String,
    /// AI Agent value set after the runner automerges the PR.
    /// Also the default for [`YoutrackStates::no_code_label`], the label used
    /// on a deliberate no-code run: no PR ever merges there, so the YouTrack
    /// workflow that closes an issue on its own PR's merge cannot reach it.
    pub done: String,
    /// AI Agent value set when a successful run deliberately produced no commits
    /// and left the `.claude-run-no-code-change` marker. `None` (the
    /// default) resolves to `done`: there is no PR for a human to review. Read
    /// through [`YoutrackStates::no_code_label`], never directly.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub no_code: Option<String>,
    /// AI Agent value set when `finalize` detects a run that cannot deliver
    /// a mergeable PR (timeout with nothing to salvage, push rejected,
    /// CI-fix ceiling reached, review session modified the read-only
    /// workdir, or a success path with no commits ahead of the base).
    /// `None` (the default) resolves to `needs_review` so a run that would
    /// otherwise park on it still does, but the dashboard loses the finer
    /// distinction; set this to a dedicated label when Needs Review is
    /// overloaded. Read through
    /// [`YoutrackStates::delivery_blocked_label`], never directly.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_blocked: Option<String>,
    /// Standard `State` field value set in the pre step.
    pub in_progress: String,
    /// Deprecated and ignored: the runner no longer writes
    /// `State` when a PR merges. A YouTrack workflow
    /// (`docs/yt-workflow-resolve-on-pr-merge.js`) resolves an issue when its
    /// own PR merges instead. Kept only so an existing action file or stored
    /// setting that names it still loads; `validate_native` warns once when
    /// it is set away from its default.
    pub state_done: String,
}

impl Default for YoutrackStates {
    fn default() -> Self {
        Self {
            queued: "Queued".to_string(),
            working: "Working".to_string(),
            code_review: "Code Review".to_string(),
            needs_review: "Needs Review".to_string(),
            failed: "Failed".to_string(),
            done: "Done".to_string(),
            no_code: None,
            delivery_blocked: None,
            in_progress: "In Progress".to_string(),
            state_done: "Done".to_string(),
        }
    }
}

impl YoutrackStates {
    /// AI Agent label for a deliberate no-code run: the configured
    /// `no_code` when set, otherwise the configured `done` label.
    pub fn no_code_label(&self) -> &str {
        self.no_code.as_deref().unwrap_or(&self.done)
    }

    /// AI Agent label for a delivery-blocked run: the
    /// configured `delivery_blocked` when set, otherwise the configured
    /// `needs_review` label so an unset config still parks the issue for a
    /// human rather than stranding it at Working.
    pub fn delivery_blocked_label(&self) -> &str {
        self.delivery_blocked
            .as_deref()
            .unwrap_or(&self.needs_review)
    }
}

/// How the runner opens the PR for a worked Forgejo issue.
///
/// `Branch` (the default) pushes a real server branch with the git CLI
/// (`git push --set-upstream origin <branch>:<branch>`, where `<branch>` is
/// resolved by name, not from the ambient `HEAD`) and opens the PR
/// over the API with an explicit `--head`, so Forgejo can always offer "Update
/// Branch" and the PR stays mergeable.
/// `Agit` runs `fj pr create -aA`, which creates a branchless PR whose head
/// lives only at `refs/pull/<N>/head`; such a PR loses its merge button the
/// moment it falls behind a base that requires an up-to-date branch. AGit is
/// kept as an explicit opt-in, never a silent fallback (the selected strategy
/// is authoritative).
///
/// Both variants are gated by the same ahead check before PR
/// creation (exactly one local branch ahead of the base), so neither can open a
/// PR for a run that produced no commits.
///
/// SPEC-3.3.8 through SPEC-3.3.19: "Targets: `forgejo` (`base_url`, `token_ref`, `pr_strategy`)".
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum PrStrategy {
    /// Push a real server branch, open the PR over the API. Always mergeable
    /// and updatable. The safe default.
    #[default]
    Branch,
    /// `fj pr create -aA`: branchless AGit PR. Opt-in; see the type docs for
    /// the merge-button footgun.
    Agit,
}

impl PrStrategy {
    /// The kebab-case wire / web-form value (`"branch"` / `"agit"`), matching
    /// the serde `rename_all` encoding.
    pub fn as_str(&self) -> &'static str {
        match self {
            PrStrategy::Branch => "branch",
            PrStrategy::Agit => "agit",
        }
    }

    /// Parse a web-form value into a strategy. An empty or unrecognized value
    /// falls back to the safe default ([`PrStrategy::Branch`]), so a malformed
    /// POST can never silently select the AGit footgun.
    pub fn from_form_value(s: &str) -> Self {
        match s {
            "agit" => PrStrategy::Agit,
            _ => PrStrategy::Branch,
        }
    }
}

/// Forgejo-side settings for the native handler.
///
/// SPEC-3.3.8 through SPEC-3.3.19: "Targets: `forgejo` (`base_url`, `token_ref`, `pr_strategy`)
/// ... any other host uses `fj`."
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ForgejoTarget {
    /// Forgejo base URL. `None` derives the host from each issue's resolved VCS
    /// integration (the current behavior).
    pub base_url: Option<String>,
    /// Name of the encrypted secret holding the Forgejo API token.
    /// `None` uses host `fj` auth. The raw token is never stored here; it is
    /// resolved from the [`crate::secrets`] store and injected at run time.
    pub token_ref: Option<String>,
    /// PR-creation strategy. Omitted deserializes to
    /// [`PrStrategy::Branch`], so existing action files get the safe,
    /// always-mergeable behavior with no migration.
    pub pr_strategy: PrStrategy,
}

/// GitHub-side settings for the native handler. A job whose
/// resolved `repo_host` is GitHub (`github.com` plus any host in `hosts`) opens
/// its PR through the GitHub `Forge` backend instead of `fj`; every other host
/// keeps using `fj` unchanged. Auto-routing means no per-action forge selector:
/// every field is optional and defaults so existing Forgejo actions validate
/// and behave identically.
///
/// SPEC-3.3.8 through SPEC-3.3.19: "`github` (`hosts`, `mcp_endpoint`, `token_ref`). A job whose
/// repository host is `github.com` or listed in `github.hosts` uses the
/// GitHub backend; any other host uses `fj`."
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct GithubTarget {
    /// Extra GitHub host(s) beyond `github.com` to treat as GitHub, e.g. GitHub
    /// Enterprise hosts. Bare hosts (no scheme). Empty by default.
    pub hosts: Vec<String>,
    /// Override for the remote GitHub MCP endpoint. Defaults to GitHub's hosted
    /// MCP server, which needs no local install.
    pub mcp_endpoint: String,
    /// Name of the encrypted secret holding the GitHub PAT, used for
    /// the MCP call, the authenticated push, and `gh`. `None` falls back to host
    /// `gh` auth / `GH_TOKEN`. The raw token is never stored here; it is resolved
    /// from the [`crate::secrets`] store and injected at run time. The PAT needs
    /// `repo` + `pull_request` scope.
    pub token_ref: Option<String>,
}

impl Default for GithubTarget {
    fn default() -> Self {
        Self {
            hosts: Vec::new(),
            mcp_endpoint: default_github_mcp_endpoint(),
            token_ref: None,
        }
    }
}

impl GithubTarget {
    /// True when every field is at its default. Used to skip serializing an
    /// untouched `github` block (see [`YoutrackConfig`]).
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// GitHub's hosted remote MCP endpoint (no local server to install).
pub fn default_github_mcp_endpoint() -> String {
    "https://api.githubcopilot.com/mcp/".to_string()
}

/// Config for the native cross-project closed-issue reporter.
/// Supplied under the action's `native:` key when `kind: closed-issue-summary`.
///
/// The run is a REPORT, not a code job: it clones no repository, starts no agent
/// session, and opens no pull request. For each nominated parent it queries
/// `projects` for the issues resolved inside a rolling `window_days` window,
/// renders counts plus a per-project listing, creates that report as a new issue
/// in `report_project` (defaulting to the parent's own project), and links it to
/// the parent with `link_type`. A hidden window marker on the parent makes the
/// whole thing idempotent, so a poll interval shorter than the window files one
/// report per window rather than one per poll.
///
/// Parents come from two independent sources, unioned: `parents` (nominated by
/// id, the mode that needs no tracker configuration) and `query` (a tracker
/// query, empty by default). `query` MUST select a `custom_field` value the
/// worker action does not, or the two race for the same issue: `actions/
/// youtrack.yml` owns `AI Agent: Queued`, so a reporting query needs its own
/// distinct value. Only query-selected parents get `custom_field` advanced to
/// `done_label` / `failed_label`; a parent nominated by id is never field-written.
///
/// `projects` and `window_days` are the distinctive keys that disambiguate this
/// variant from the other native configs under the untagged `native:` block, so
/// a shipped action MUST set at least one of them.
///
/// SPEC-3.4.1: schema backing the closed-issue summary action's targets, window,
/// rendering and idempotency-marker requirements.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClosedIssueSummaryConfig {
    /// Master enable toggle. `true` (the default) runs the handler; `false` makes
    /// a run a no-op.
    pub enabled: bool,
    /// Issues to hang each report off, nominated by id (e.g. `["PROJ-100"]`),
    /// typically the milestone being reported against. Reported for on every run,
    /// subject to the idempotency marker. Empty by default.
    pub parents: Vec<String>,
    /// Optional tracker query selecting further parents dynamically. Empty (the
    /// default) means no query is run at all. See the type docs for the
    /// partitioning rule this query must obey.
    pub query: String,
    /// Custom field advanced on a query-selected parent once its report is filed.
    pub custom_field: String,
    /// Value written to `custom_field` after a query-selected parent's report is
    /// filed, which is what drops it back out of `query`.
    pub done_label: String,
    /// Value written to `custom_field` when a query-selected parent's report
    /// could not be filed.
    pub failed_label: String,
    /// Project short names the report counts closed issues across, e.g.
    /// `["CLAUDE", "DELTA"]`. Empty reports nothing, so the action must be given the
    /// projects to read.
    pub projects: Vec<String>,
    /// Length of the rolling reporting window in days, counting back from today
    /// inclusive (7 covers today plus the previous six days).
    pub window_days: u32,
    /// Project short name the report issue is created in. `None` (the default)
    /// creates it in the parent's own project, so no site-specific project has to
    /// be configured.
    pub report_project: Option<String>,
    /// Link type used to attach the report to its parent. Default `subtask of`,
    /// applied as `<report> subtask of <parent>`.
    pub link_type: String,
    /// Summary line of the report issue. `{start}`, `{end}`, `{days}`, `{total}`
    /// and `{parent}` are substituted.
    pub summary_template: String,
    /// Cap on how many issues are LISTED per project in the report body. Counts
    /// are always exact (the query is fully paginated); a project over the cap
    /// renders the cap plus an explicit "and N more" line, never a silent
    /// truncation.
    pub max_listed_per_project: usize,
}

impl Default for ClosedIssueSummaryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            parents: Vec::new(),
            query: String::new(),
            custom_field: default_custom_field(),
            done_label: "Done".to_string(),
            failed_label: "Failed".to_string(),
            projects: Vec::new(),
            window_days: 7,
            report_project: None,
            link_type: "subtask of".to_string(),
            summary_template: "Closed-issue summary: {start} .. {end}".to_string(),
            max_listed_per_project: 100,
        }
    }
}

/// SPEC-3.1.1 through SPEC-3.1.12: "An action is a YAML file `*.yml` in `<config dir>/actions/` ...
/// Parsing rejects unknown fields (`deny_unknown_fields`)."
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pub name: String,

    /// Dispatch discriminator. Defaults to `scripted`.
    #[serde(default)]
    pub kind: ActionKind,

    #[serde(default)]
    pub workdir_base: Option<String>,

    /// `scripted` only: plain environment variables for this
    /// action's snippets, overriding the runner's own.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,

    /// `scripted` only: environment variable to the name of a
    /// secret in the store, decrypted when the run starts. The snippets get the
    /// value in their environment; the `claude` child does not.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<String, String>,

    /// Required for `scripted` actions; optional (and ignored) for native
    /// kinds, which produce their jobs in the Rust handler instead.
    #[serde(default)]
    pub input: Option<InputBlock>,

    #[serde(default)]
    pub dedup_key: Option<String>,

    #[serde(default)]
    pub filter: Option<Script>,

    #[serde(default)]
    pub pre: Vec<Script>,

    /// Required for `scripted` actions; optional (and ignored) for native
    /// kinds.
    #[serde(default)]
    pub prompt: Option<Script>,

    /// Typed config for native kinds; required when `kind` is native, absent
    /// for `scripted`.
    #[serde(default)]
    pub native: Option<NativeConfig>,

    #[serde(default)]
    pub claude: ClaudeBlock,

    #[serde(default)]
    pub post: Vec<Script>,

    #[serde(default)]
    pub output: OutputBlock,

    #[serde(default)]
    pub limits: Limits,

    /// Keyed parallel execution. Defaults to strictly sequential
    /// (`max_parallel: 1`) so existing actions are unchanged.
    #[serde(default)]
    pub concurrency: Concurrency,

    #[serde(default)]
    pub schedule: Option<Schedule>,

    /// Optional URL template for rendering job keys as clickable links in the
    /// web UI. `{key}` is substituted with the job key. Example:
    /// `https://youtrack.example.com/issue/{key}`. Optional override: YouTrack
    /// actions default to the Auth card's base URL.
    #[serde(default)]
    pub link_template: Option<String>,

    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

/// SPEC-3.1.1 through SPEC-3.1.12: "Optional `link_template` renders a job key as a clickable link
/// in the web UI, substituting `{key}`; other `{...}` tokens pass through
/// unchanged."
pub fn render_link(template: &str, key: &str) -> String {
    template.replace("{key}", key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_kind_all_lists_every_variant() {
        // The web UI's new-action picker iterates `ALL`, so a kind
        // missing from it would be uncreatable from the UI. The match below is
        // exhaustive, so adding a variant breaks this test until `ALL` grows.
        for kind in ActionKind::ALL {
            match kind {
                ActionKind::Scripted | ActionKind::Youtrack | ActionKind::ClosedIssueSummary => {}
            }
        }
        let mut names: Vec<&str> = ActionKind::ALL.iter().map(|k| k.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), ActionKind::ALL.len(), "duplicate kind in ALL");
        assert_eq!(names.len(), 3, "a new ActionKind must be added to ALL");
    }

    #[test]
    fn render_link_substitutes_key() {
        assert_eq!(
            render_link("https://youtrack.example.com/issue/{key}", "MX-16"),
            "https://youtrack.example.com/issue/MX-16"
        );
    }

    #[test]
    fn render_link_leaves_unknown_tokens_alone() {
        assert_eq!(render_link("/{repo}/{key}", "PR-42"), "/{repo}/PR-42");
    }

    #[test]
    fn script_field_accepts_string_and_mapping_forms() {
        let yaml = r#"
name: t
input:
  command: "echo []"
filter:
  run: "exit 0"
  shell: bash
pre:
  - "print pre"
prompt:
  run: "print hi"
post:
  - run: "echo done"
    shell: sh
"#;
        let action: Action = serde_yaml::from_str(yaml).unwrap();

        // Default kind is scripted.
        assert_eq!(action.kind, ActionKind::Scripted);

        // Plain string -> default interpreter (nu).
        let input = action.input.as_ref().unwrap();
        assert_eq!(input.command.code(), "echo []");
        assert_eq!(input.command.shell(), None);

        // Mapping with explicit shell.
        let filter = action.filter.as_ref().unwrap();
        assert_eq!(filter.code(), "exit 0");
        assert_eq!(filter.shell(), Some("bash"));

        // List of plain strings.
        assert_eq!(action.pre[0].code(), "print pre");
        assert_eq!(action.pre[0].shell(), None);

        // Mapping with omitted shell -> default (nu).
        let prompt = action.prompt.as_ref().unwrap();
        assert_eq!(prompt.code(), "print hi");
        assert_eq!(prompt.shell(), None);

        // List of mappings.
        assert_eq!(action.post[0].code(), "echo done");
        assert_eq!(action.post[0].shell(), Some("sh"));
    }

    const MINIMAL: &str = "name: demo\ninput:\n  command: echo '[]'\nprompt: do the thing\n";

    #[test]
    fn validate_str_accepts_minimal_action() {
        let loaded = validate_str(MINIMAL, "<candidate>").expect("valid");
        assert_eq!(loaded.action.name, "demo");
        assert_eq!(loaded.yaml_sha256.len(), 64);
    }

    #[test]
    fn validate_str_rejects_missing_prompt() {
        let raw = "name: demo\ninput:\n  command: echo '[]'\nprompt: \"\"\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        assert!(matches!(err, Error::ActionMissingField { field, .. } if field == "prompt"));
    }

    #[test]
    fn validate_str_rejects_unknown_field() {
        let raw = format!("{MINIMAL}bogus: nope\n");
        assert!(matches!(
            validate_str(&raw, "<candidate>").unwrap_err(),
            Error::Yaml(_)
        ));
    }

    const NATIVE: &str = "name: yt\nkind: youtrack\nnative: {}\n";

    #[test]
    fn validate_str_accepts_native_action_without_script_fields() {
        let loaded = validate_str(NATIVE, "<candidate>").expect("valid native");
        assert_eq!(loaded.action.kind, ActionKind::Youtrack);
        assert!(loaded.action.kind.is_native());
        assert!(loaded.action.input.is_none());
        assert!(loaded.action.prompt.is_none());
        // A bare `native: {}` resolves every field to its default.
        assert_eq!(
            loaded.action.native,
            Some(NativeConfig::Youtrack(Box::default()))
        );
    }

    #[test]
    fn native_config_defaults_match_the_scripted_action() {
        let raw = "name: yt\nkind: youtrack\nnative: {}\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(cfg.youtrack.query, "-Resolved AI Agent: Queued");
        assert_eq!(cfg.youtrack.custom_field, "AI Agent");
        assert_eq!(cfg.youtrack.states.queued, "Queued");
        assert_eq!(cfg.youtrack.states.working, "Working");
        assert_eq!(cfg.youtrack.states.code_review, "Code Review");
        assert_eq!(cfg.youtrack.states.needs_review, "Needs Review");
        assert_eq!(cfg.youtrack.states.failed, "Failed");
        assert_eq!(cfg.youtrack.states.in_progress, "In Progress");
        // No prompt override by default; the built-in prompt is used.
        assert!(cfg.youtrack.prompt.is_none());
        assert!(cfg.youtrack.base_url.is_none());
        assert!(cfg.youtrack.token_ref.is_none());
        assert!(cfg.forgejo.base_url.is_none());
        assert!(cfg.forgejo.token_ref.is_none());
        // An omitted pr_strategy deserializes to the safe,
        // always-mergeable branch-backed strategy, so no migration is needed.
        assert_eq!(cfg.forgejo.pr_strategy, PrStrategy::Branch);
        // The github block defaults to the hosted MCP endpoint, no
        // extra hosts, and host gh auth (no token_ref).
        assert!(cfg.github.hosts.is_empty());
        assert_eq!(
            cfg.github.mcp_endpoint,
            "https://api.githubcopilot.com/mcp/"
        );
        assert!(cfg.github.token_ref.is_none());
    }

    /// The dependency gate defaults to on, a 5m re-check backoff, and
    /// blocking on `depends on` / `parent for`. A bare
    /// `native: {}` resolves them.
    #[test]
    fn native_config_dependency_gate_defaults() {
        let loaded = validate_str(NATIVE, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        let deps = &cfg.youtrack.dependencies;
        assert!(deps.enabled);
        assert_eq!(deps.recheck_timeout, "5m");
        assert_eq!(deps.block_on, vec!["depends on", "parent for"]);
        assert!(deps.block_cross_project);
        assert!(!deps.settle_parked, "the strict gate is the default");
    }

    /// An untouched `dependencies` block round-trips out of the
    /// serialized YAML (`skip_serializing_if`), so saving an action through the
    /// web form does not write a redundant block.
    #[test]
    fn native_config_dependency_gate_skips_serializing_default() {
        let cfg = YoutrackConfig::default();
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        assert!(
            !yaml.contains("dependencies"),
            "default dependencies must not serialize: {yaml}"
        );
    }

    /// A non-humantime `recheck_timeout` is rejected at load with a
    /// typed `ActionInvalidField`, so a bad value fails fast rather than silently
    /// falling back at gate time.
    #[test]
    fn validate_str_rejects_bad_recheck_timeout() {
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    dependencies:\n      recheck_timeout: \"not-a-duration\"\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        assert!(
            matches!(&err, Error::ActionInvalidField { field, .. }
                if field == "native.youtrack.dependencies.recheck_timeout"),
            "got {err:?}"
        );
    }

    /// SPEC-3.3.33/SPEC-3.3.34: the three resolution outcomes a `*_env` key
    /// and its default variable can produce: a named variable, the default
    /// variable, and neither set (disabled).
    #[test]
    fn resolved_command_resolve_named_variable_wins_over_default() {
        let resolved =
            ResolvedCommand::resolve(Some("MY_CHECK"), "CLAUDE_RUN_CHECK_COMMAND", |k| match k {
                "MY_CHECK" => Some("cargo test".to_string()),
                "CLAUDE_RUN_CHECK_COMMAND" => Some("scripts/check.sh".to_string()),
                _ => None,
            });
        assert_eq!(
            resolved,
            ResolvedCommand::Command {
                var: "MY_CHECK".to_string(),
                words: vec!["cargo".to_string(), "test".to_string()],
            }
        );
    }

    #[test]
    fn resolved_command_resolve_falls_back_to_default_variable() {
        let resolved = ResolvedCommand::resolve(None, "CLAUDE_RUN_CHECK_COMMAND", |k| {
            (k == "CLAUDE_RUN_CHECK_COMMAND").then(|| "cargo test".to_string())
        });
        assert_eq!(
            resolved,
            ResolvedCommand::Command {
                var: "CLAUDE_RUN_CHECK_COMMAND".to_string(),
                words: vec!["cargo".to_string(), "test".to_string()],
            }
        );
    }

    #[test]
    fn resolved_command_resolve_is_disabled_when_neither_is_set() {
        let resolved = ResolvedCommand::resolve(None, "CLAUDE_RUN_CHECK_COMMAND", |_| None);
        assert_eq!(resolved, ResolvedCommand::Disabled);
    }

    /// SPEC-3.3.35: a named `*_env` key pointing at an unset variable is an
    /// incomplete configuration at run time, not a disabled command: the
    /// default is never consulted once a key is named.
    #[test]
    fn resolved_command_resolve_named_key_with_unset_variable_is_unset_var() {
        let resolved =
            ResolvedCommand::resolve(Some("MY_CHECK"), "CLAUDE_RUN_CHECK_COMMAND", |k| {
                (k == "CLAUDE_RUN_CHECK_COMMAND").then(|| "scripts/check.sh".to_string())
            });
        assert_eq!(
            resolved,
            ResolvedCommand::UnsetVar {
                var: "MY_CHECK".to_string(),
            }
        );
    }

    /// SPEC-3.3.34: a variable that is set but empty or unparsable is
    /// `Invalid`, fatal at daemon start.
    #[test]
    fn resolved_command_resolve_empty_value_is_invalid() {
        let resolved =
            ResolvedCommand::resolve(None, "CLAUDE_RUN_CHECK_COMMAND", |_| Some("  ".to_string()));
        assert!(
            matches!(&resolved, ResolvedCommand::Invalid { var, reason }
                if var == "CLAUDE_RUN_CHECK_COMMAND" && reason == "is empty"),
            "got {resolved:?}"
        );
    }

    #[test]
    fn resolved_command_resolve_unparsable_value_is_invalid() {
        let resolved = ResolvedCommand::resolve(None, "CLAUDE_RUN_CHECK_COMMAND", |_| {
            Some("unterminated \"quote".to_string())
        });
        assert!(
            matches!(&resolved, ResolvedCommand::Invalid { var, reason }
                if var == "CLAUDE_RUN_CHECK_COMMAND" && reason == "could not be split into shell words"),
            "got {resolved:?}"
        );
    }

    /// SPEC-3.3.34: a `check_command_env` variable that is set but empty or
    /// unparsable stops the daemon at start (via `validate_str`, which
    /// `validate_native` runs), naming the variable and the action.
    #[test]
    fn validate_str_rejects_invalid_check_command_env_variable() {
        let _guard = crate::testutil::path_env_lock();
        let prev = std::env::var("CLAUDE_TEST_CHECK_CMD").ok();
        std::env::set_var("CLAUDE_TEST_CHECK_CMD", "");
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    check_command_env: CLAUDE_TEST_CHECK_CMD\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        match prev {
            Some(v) => std::env::set_var("CLAUDE_TEST_CHECK_CMD", v),
            None => std::env::remove_var("CLAUDE_TEST_CHECK_CMD"),
        }
        assert!(
            matches!(&err, Error::ActionInvalidField { field, reason, .. }
                if field == "native.youtrack.check_command_env"
                    && reason.contains("CLAUDE_TEST_CHECK_CMD")),
            "got {err:?}"
        );
    }

    /// Same as above for `install_hooks_command_env`, with an unparsable
    /// rather than empty value.
    #[test]
    fn validate_str_rejects_invalid_install_hooks_command_env_variable() {
        let _guard = crate::testutil::path_env_lock();
        let prev = std::env::var("CLAUDE_TEST_HOOKS_CMD").ok();
        std::env::set_var("CLAUDE_TEST_HOOKS_CMD", "unterminated \"quote");
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    install_hooks_command_env: CLAUDE_TEST_HOOKS_CMD\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        match prev {
            Some(v) => std::env::set_var("CLAUDE_TEST_HOOKS_CMD", v),
            None => std::env::remove_var("CLAUDE_TEST_HOOKS_CMD"),
        }
        assert!(
            matches!(&err, Error::ActionInvalidField { field, reason, .. }
                if field == "native.youtrack.install_hooks_command_env"
                    && reason.contains("CLAUDE_TEST_HOOKS_CMD")),
            "got {err:?}"
        );
    }

    /// An unset `check_command_env` variable is fine at daemon start
    /// (deferred to run time as an incomplete configuration), unlike an
    /// empty or unparsable one.
    #[test]
    fn validate_str_accepts_check_command_env_naming_an_unset_variable() {
        let _guard = crate::testutil::path_env_lock();
        std::env::remove_var("CLAUDE_TEST_UNSET_CHECK_CMD");
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    check_command_env: CLAUDE_TEST_UNSET_CHECK_CMD\n";
        validate_str(raw, "<candidate>").unwrap();
    }

    /// `limits.review_timeout_seconds: 0` is rejected at load: a
    /// zero-second review session can never do anything, so it fails fast
    /// instead of silently reading as a crash/no-marker NoVerdict at run time.
    #[test]
    fn validate_str_rejects_zero_review_timeout() {
        let raw = "name: yt\nkind: youtrack\nlimits:\n  review_timeout_seconds: 0\nnative:\n  youtrack: {}\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        assert!(
            matches!(&err, Error::ActionInvalidField { field, .. }
                if field == "limits.review_timeout_seconds"),
            "got {err:?}"
        );
    }

    /// SPEC-3.2.13: `limits.step_timeout_seconds: 0` is rejected at load,
    /// since it would end every script step the moment it started; any
    /// positive value loads.
    #[test]
    fn validate_str_rejects_zero_step_timeout() {
        let body = "input:\n  command: \"[]\"\nprompt: hi\n";
        let err = validate_str(
            &format!("name: t\nlimits:\n  step_timeout_seconds: 0\n{body}"),
            "<candidate>",
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::ActionInvalidField { field, .. }
                if field == "limits.step_timeout_seconds"),
            "got {err:?}"
        );
        let ok = validate_str(
            &format!("name: t\nlimits:\n  step_timeout_seconds: 5\n{body}"),
            "<candidate>",
        )
        .unwrap();
        assert_eq!(ok.action.limits.step_timeout_seconds, Some(5));
    }

    /// An action that omits `limits.review_timeout_seconds` entirely loads
    /// fine; the default lives in `RunnerDefaults::review_timeout_seconds`,
    /// not here.
    #[test]
    fn validate_str_accepts_missing_review_timeout() {
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack: {}\n";
        validate_str(raw, "<candidate>").unwrap();
    }

    use crate::testutil::capture_logs;

    /// An action file that still sets `wait_seconds` or
    /// `check_interval_seconds` keeps loading (they are parsed, not rejected),
    /// with one deprecation warning naming them.
    #[test]
    fn automerge_deprecated_wait_fields_still_load_with_one_warning() {
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    automerge:\n      enabled: true\n      wait_seconds: 600\n      check_interval_seconds: 15\n";
        let (loaded, logs) = capture_logs(|| validate_str(raw, "<candidate>").unwrap());
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert!(cfg.youtrack.automerge.enabled);
        assert_eq!(cfg.youtrack.automerge.wait_seconds, 600);
        assert_eq!(cfg.youtrack.automerge.check_interval_seconds, 15);
        assert_eq!(
            logs.matches("deprecated").count(),
            1,
            "expected exactly one deprecation warning, got:\n{logs}"
        );
    }

    /// An action that only sets `automerge.enabled` (the still-live field)
    /// loads with no deprecation warning.
    #[test]
    fn automerge_enabled_alone_loads_with_no_deprecation_warning() {
        let raw =
            "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    automerge:\n      enabled: true\n";
        let (loaded, logs) = capture_logs(|| validate_str(raw, "<candidate>").unwrap());
        assert!(loaded.action.native.is_some());
        assert!(
            !logs.contains("deprecated"),
            "expected no deprecation warning, got:\n{logs}"
        );
    }

    /// A valid humantime `recheck_timeout` and an `enabled: false`
    /// override parse cleanly.
    #[test]
    fn native_config_parses_dependency_overrides() {
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    dependencies:\n      enabled: false\n      recheck_timeout: 30s\n      block_on:\n        - depends on\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        let deps = &cfg.youtrack.dependencies;
        assert!(!deps.enabled);
        assert_eq!(deps.recheck_timeout, "30s");
        assert_eq!(deps.block_on, vec!["depends on"]);
    }

    #[test]
    fn native_config_parses_forgejo_pr_strategy() {
        // An explicit `pr_strategy: agit` selects the AGit strategy;
        // the kebab-case value matches the serde encoding, and an unknown value
        // is rejected by `deny_unknown_fields` semantics on the enum.
        let raw = "\
name: yt
kind: youtrack
native:
  forgejo:
    pr_strategy: agit
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(cfg.forgejo.pr_strategy, PrStrategy::Agit);

        let bogus = raw.replace("agit", "rebase-magic");
        assert!(matches!(
            validate_str(&bogus, "<candidate>").unwrap_err(),
            Error::Yaml(_)
        ));
    }

    #[test]
    fn native_config_parses_youtrack_prompt_override() {
        // An explicit `prompt` is a full-replacement override that
        // round-trips through the loader (block scalar keeps its trailing
        // newline).
        let raw = "\
name: yt
kind: youtrack
native:
  youtrack:
    prompt: |
      Work {{key}}: {{summary}}
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(
            cfg.youtrack.prompt.as_deref(),
            Some("Work {{key}}: {{summary}}\n")
        );
    }

    /// An untouched `prompt_preset` stays out of the serialized YAML, so
    /// existing action files are unchanged by the field.
    #[test]
    fn prompt_preset_default_is_omitted_on_serialize() {
        let cfg = YoutrackConfig::default();
        assert_eq!(cfg.youtrack.prompt_preset, PromptPreset::Default);
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        assert!(
            !yaml.contains("prompt_preset"),
            "default prompt_preset must not serialize: {yaml}"
        );
    }

    /// An untouched `audit_project` stays out of the serialized YAML, so
    /// existing action files are unchanged by the field.
    #[test]
    fn audit_project_default_is_omitted_on_serialize() {
        let cfg = YoutrackConfig::default();
        assert_eq!(cfg.youtrack.audit_project, "AUDIT");
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        assert!(
            !yaml.contains("audit_project"),
            "default audit_project must not serialize: {yaml}"
        );
    }

    #[test]
    fn audit_project_substitutes_into_query_and_round_trips() {
        let raw = "\
name: yt
kind: youtrack
native:
  youtrack:
    query: \"project: {{audit_project}} tag: Audit-*\"
    audit_project: AUD2
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = &loaded.action.native else {
            panic!("expected youtrack native config");
        };
        // The placeholder is preserved on the stored field...
        assert_eq!(
            cfg.youtrack.query,
            "project: {{audit_project}} tag: Audit-*"
        );
        assert_eq!(cfg.youtrack.audit_project, "AUD2");
        // ...and substituted only when the query is resolved for use.
        assert_eq!(cfg.youtrack.resolved_query(), "project: AUD2 tag: Audit-*");

        let yaml = serde_yaml::to_string(&loaded.action).unwrap();
        assert!(yaml.contains("audit_project: AUD2"), "{yaml}");
        let reloaded = validate_str(&yaml, "<roundtrip>").unwrap();
        assert_eq!(reloaded.action.native, loaded.action.native);
    }

    /// An untouched `audit_target_type` stays out of the serialized YAML, so
    /// existing action files are unchanged by the field.
    #[test]
    fn audit_target_type_default_is_omitted_on_serialize() {
        let cfg = YoutrackConfig::default();
        assert_eq!(cfg.youtrack.audit_target_type, "Epic");
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        assert!(
            !yaml.contains("audit_target_type"),
            "default audit_target_type must not serialize: {yaml}"
        );
    }

    #[test]
    fn audit_target_type_non_default_round_trips() {
        let raw = "\
name: yt
kind: youtrack
native:
  youtrack:
    audit_target_type: Story
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = &loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(cfg.youtrack.audit_target_type, "Story");

        let yaml = serde_yaml::to_string(&loaded.action).unwrap();
        assert!(yaml.contains("audit_target_type: Story"), "{yaml}");
        let reloaded = validate_str(&yaml, "<roundtrip>").unwrap();
        assert_eq!(reloaded.action.native, loaded.action.native);
    }

    #[test]
    fn prompt_preset_audit_round_trips() {
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    prompt_preset: audit\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = &loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(cfg.youtrack.prompt_preset, PromptPreset::Audit);

        let yaml = serde_yaml::to_string(&loaded.action).unwrap();
        assert!(yaml.contains("prompt_preset: audit"), "{yaml}");
        let reloaded = validate_str(&yaml, "<roundtrip>").unwrap();
        assert_eq!(reloaded.action.native, loaded.action.native);
    }

    /// A typo or a non-string preset is rejected at load naming the field, not
    /// as the untagged enum's anonymous "did not match any variant".
    #[test]
    fn unknown_prompt_preset_is_rejected_naming_the_field() {
        for (value, shown) in [("audt", "`audt`"), ("[audit]", "Sequence")] {
            let raw = format!(
                "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    prompt_preset: {value}\n"
            );
            let err = validate_str(&raw, "<candidate>").unwrap_err();
            let Error::ActionInvalidField {
                name,
                field,
                reason,
                path,
            } = &err
            else {
                panic!("expected ActionInvalidField for {value}, got {err:?}");
            };
            assert_eq!(name, "yt");
            assert_eq!(field, "native.youtrack.prompt_preset");
            assert_eq!(path, "<candidate>");
            assert!(reason.contains(shown), "{reason}");
            assert!(
                reason.ends_with("expected one of: default, audit"),
                "{reason}"
            );
        }
    }

    #[test]
    fn prompt_source_displays_override_or_builtin_preset() {
        assert_eq!(PromptSource::Override.to_string(), "override");
        assert_eq!(
            PromptSource::Builtin(PromptPreset::Default).to_string(),
            "builtin:default"
        );
        assert_eq!(
            PromptSource::Builtin(PromptPreset::Audit).to_string(),
            "builtin:audit"
        );

        let mut src = YoutrackSource {
            prompt_preset: PromptPreset::Audit,
            ..YoutrackSource::default()
        };
        assert_eq!(
            src.prompt_source(),
            PromptSource::Builtin(PromptPreset::Audit)
        );
        src.prompt = Some("custom".to_string());
        assert_eq!(src.prompt_source(), PromptSource::Override);

        let reporter = NativeConfig::ClosedIssueSummary(Box::default());
        assert_eq!(reporter.prompt_source(), None);
    }

    #[test]
    fn youtrack_automerge_defaults_to_disabled_when_absent() {
        // A youtrack config with no `automerge` block deserializes to
        // the disabled defaults, so the existing finalize behavior is unchanged.
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack: {}\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(cfg.youtrack.automerge, Automerge::default());
        assert!(!cfg.youtrack.automerge.enabled);
        assert_eq!(cfg.youtrack.automerge.wait_seconds, 1800);
        assert_eq!(cfg.youtrack.automerge.check_interval_seconds, 30);
    }

    #[test]
    fn youtrack_automerge_round_trips_through_yaml() {
        // An explicit `automerge` block parses its fields and survives
        // a serialize -> deserialize round-trip unchanged.
        let raw = "\
name: yt
kind: youtrack
native:
  youtrack:
    automerge:
      enabled: true
      wait_seconds: 600
      check_interval_seconds: 15
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        let am = &cfg.youtrack.automerge;
        assert!(am.enabled);
        assert_eq!(am.wait_seconds, 600);
        assert_eq!(am.check_interval_seconds, 15);

        // Round-trip: serializing then re-parsing yields the same struct.
        let yaml = serde_yaml::to_string(am).unwrap();
        let back: Automerge = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(*am, back);

        // An unknown key inside the block is rejected (deny_unknown_fields).
        let bogus = raw.replace("wait_seconds: 600", "wait_secondz: 600");
        assert!(matches!(
            validate_str(&bogus, "<candidate>").unwrap_err(),
            Error::Yaml(_)
        ));
    }

    #[test]
    fn youtrack_install_hooks_defaults_to_true_when_absent() {
        // A youtrack config with no `install_hooks` key deserializes to the
        // enabled default, so existing actions keep installing hooks.
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack: {}\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert!(cfg.youtrack.install_hooks);
    }

    #[test]
    fn youtrack_install_hooks_default_is_omitted_on_serialize() {
        let src = YoutrackSource::default();
        let yaml = serde_yaml::to_string(&src).unwrap();
        assert!(
            !yaml.contains("install_hooks"),
            "default install_hooks must be omitted from serialized YAML, got:\n{yaml}"
        );
    }

    #[test]
    fn youtrack_install_hooks_false_round_trips_through_yaml() {
        let raw = "\
name: yt
kind: youtrack
native:
  youtrack:
    install_hooks: false
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert!(!cfg.youtrack.install_hooks);

        let yaml = serde_yaml::to_string(&cfg.youtrack).unwrap();
        assert!(yaml.contains("install_hooks: false"));
        let back: YoutrackSource = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(cfg.youtrack, back);
    }

    fn youtrack_cfg(raw: &str) -> YoutrackSource {
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        cfg.youtrack
    }

    /// SPEC-3.3.6: the defaults table, for both blocks.
    #[test]
    fn privacy_defaults_follow_the_spec_table() {
        let src = youtrack_cfg("name: yt\nkind: youtrack\nnative:\n  youtrack: {}\n");
        assert_eq!(
            src.privacy.block(RepoVisibility::Public),
            PrivacyBlock {
                remove_private_references: true,
                include_system_references: false,
                include_ac: false,
            }
        );
        assert_eq!(
            src.privacy.block(RepoVisibility::Private),
            PrivacyBlock {
                remove_private_references: false,
                include_system_references: true,
                include_ac: true,
            }
        );
    }

    /// SPEC-3.3.27: an unknown visibility uses the public block.
    #[test]
    fn unknown_visibility_uses_the_public_block() {
        let p = Privacy::default();
        assert_eq!(
            p.block(RepoVisibility::Unknown),
            p.block(RepoVisibility::Public)
        );
    }

    #[test]
    fn privacy_default_is_omitted_on_serialize() {
        let yaml = serde_yaml::to_string(&YoutrackSource::default()).unwrap();
        assert!(!yaml.contains("privacy"), "got:\n{yaml}");
        assert!(!yaml.contains("repo_visibility"), "got:\n{yaml}");
    }

    /// A partial block keeps its own block's defaults for the unset keys, and
    /// the set values round-trip through YAML.
    #[test]
    fn privacy_non_default_values_round_trip_and_keep_the_other_defaults() {
        let raw = "\
name: yt
kind: youtrack
native:
  youtrack:
    privacy:
      forge:
        repo:
          public:
            include_ac: true
          private:
            remove_private_references: true
";
        let src = youtrack_cfg(raw);
        let public = src.privacy.block(RepoVisibility::Public);
        assert!(public.include_ac && public.remove_private_references);
        assert!(!public.include_system_references);
        let private = src.privacy.block(RepoVisibility::Private);
        assert!(private.remove_private_references);
        assert!(private.include_system_references && private.include_ac);

        let yaml = serde_yaml::to_string(&src).unwrap();
        assert!(!yaml.contains("include_system_references"), "{yaml}");
        let back: YoutrackSource = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(src, back);
    }

    #[test]
    fn privacy_rejects_an_unknown_key() {
        let raw = "name: yt\nkind: youtrack\nnative:\n  youtrack:\n    privacy:\n      forge:\n        repo:\n          public:\n            bogus: true\n";
        assert!(validate_str(raw, "<candidate>").is_err());
    }

    #[test]
    fn native_config_parses_github_block() {
        // The optional github block parses its hosts / mcp_endpoint /
        // token_ref; unknown keys inside it are still rejected.
        let raw = "\
name: yt
kind: youtrack
native:
  github:
    hosts:
      - ghe.example.com
    mcp_endpoint: https://ghe.example.com/api/mcp/
    token_ref: gh-prod
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(cfg.github.hosts, vec!["ghe.example.com".to_string()]);
        assert_eq!(cfg.github.mcp_endpoint, "https://ghe.example.com/api/mcp/");
        assert_eq!(cfg.github.token_ref.as_deref(), Some("gh-prod"));

        let bogus = format!("{raw}    bogus: nope\n");
        assert!(matches!(
            validate_str(&bogus, "<candidate>").unwrap_err(),
            Error::Yaml(_)
        ));
    }

    #[test]
    fn native_config_parses_overrides_and_rejects_unknown_keys() {
        let raw = "\
name: yt
kind: youtrack
native:
  youtrack:
    base_url: https://yt.example
    token_ref: yt-prod
    query: \"-Resolved AI Agent: Ready\"
    custom_field: Bot State
    states:
      queued: Ready
      working: Busy
  forgejo:
    base_url: https://forge.example
    token_ref: fj-prod
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(cfg.youtrack.base_url.as_deref(), Some("https://yt.example"));
        assert_eq!(cfg.youtrack.token_ref.as_deref(), Some("yt-prod"));
        assert_eq!(cfg.youtrack.query, "-Resolved AI Agent: Ready");
        assert_eq!(cfg.youtrack.custom_field, "Bot State");
        // Overridden labels apply; the rest keep their defaults.
        assert_eq!(cfg.youtrack.states.queued, "Ready");
        assert_eq!(cfg.youtrack.states.working, "Busy");
        assert_eq!(cfg.youtrack.states.code_review, "Code Review");
        assert_eq!(
            cfg.forgejo.base_url.as_deref(),
            Some("https://forge.example")
        );
        assert_eq!(cfg.forgejo.token_ref.as_deref(), Some("fj-prod"));

        let bogus = format!("{raw}    bogus: nope\n");
        assert!(matches!(
            validate_str(&bogus, "<candidate>").unwrap_err(),
            Error::Yaml(_)
        ));
    }

    #[test]
    fn validate_str_rejects_native_action_without_native_config() {
        let raw = "name: yt\nkind: youtrack\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        assert!(matches!(err, Error::ActionMissingField { field, .. } if field == "native"));
    }

    /// The shipped `actions/youtrack.yml` migrated to the native form: it loads,
    /// is recognized as a native youtrack action with no script-bearing fields,
    /// and round-trips through serialize -> parse unchanged (AC2 + AC4).
    #[test]
    fn shipped_youtrack_action_is_native_and_round_trips() {
        const SHIPPED: &str = include_str!("../actions/youtrack.yml");
        let loaded = validate_str(SHIPPED, "actions/youtrack.yml").expect("shipped action valid");
        let action = loaded.action;

        assert_eq!(action.name, "youtrack");
        assert_eq!(action.kind, ActionKind::Youtrack);
        // No script-bearing fields remain on the migrated file.
        assert!(action.input.is_none());
        assert!(action.filter.is_none());
        assert!(action.pre.is_empty());
        assert!(action.prompt.is_none());
        assert!(action.post.is_empty());

        let Some(NativeConfig::Youtrack(cfg)) = &action.native else {
            panic!("expected youtrack native config");
        };
        // Excludes audit runs (tagged `Audit-*` in the audit project), which `audit-run.yml` owns,
        // so it differs from the site-agnostic `default_query()`. The `{{audit_project}}` placeholder resolves
        // against `audit_project`, AUDIT by default.
        assert_eq!(
            cfg.youtrack.query,
            "(project: -{{audit_project}} or tag: -Audit-*) and -Resolved AI Agent: Queued"
        );
        assert_eq!(cfg.youtrack.audit_project, "AUDIT");
        assert_eq!(
            cfg.youtrack.resolved_query(),
            "(project: -AUDIT or tag: -Audit-*) and -Resolved AI Agent: Queued"
        );
        assert_eq!(cfg.youtrack.custom_field, "AI Agent");
        // The worker runs the built-in engineering prompt, with no YAML override.
        assert!(cfg.youtrack.prompt.is_none());
        assert_eq!(cfg.youtrack.prompt_preset, PromptPreset::Default);
        assert_eq!(
            action
                .native
                .as_ref()
                .and_then(|n| n.prompt_source())
                .map(|s| s.to_string())
                .as_deref(),
            Some("builtin:default")
        );
        // Generic blocks stay on the Action, not in the native config.
        assert_eq!(action.workdir_base, None);
        assert_eq!(action.limits.max_attempts_per_key, Some(3));

        // Serialize -> parse round-trip yields an identical native config.
        let reserialized = serde_yaml::to_string(&action).unwrap();
        let reloaded = validate_str(&reserialized, "<roundtrip>").unwrap();
        assert_eq!(reloaded.action.native, action.native);
        assert_eq!(reloaded.action.kind, action.kind);
    }

    /// The shipped `actions/audit-run.yml`: audit query, audit prompt
    /// preset, product write projects, same-project gate, automerge.
    #[test]
    fn shipped_audit_run_action_is_native_and_round_trips() {
        const SHIPPED: &str = include_str!("../actions/audit-run.yml");
        let loaded = validate_str(SHIPPED, "actions/audit-run.yml").expect("shipped action valid");
        let action = loaded.action;

        assert_eq!(action.name, "audit-run");
        assert_eq!(action.kind, ActionKind::Youtrack);
        // Config only: no script-bearing fields on a native action.
        assert!(action.input.is_none());
        assert!(action.filter.is_none());
        assert!(action.pre.is_empty());
        assert!(action.prompt.is_none());
        assert!(action.post.is_empty());

        let Some(NativeConfig::Youtrack(cfg)) = &action.native else {
            panic!("expected youtrack native config");
        };
        assert_eq!(
            cfg.youtrack.query,
            "-Resolved AI Agent: Queued project: {{audit_project}} tag: Audit-*"
        );
        assert_eq!(cfg.youtrack.audit_project, "AUDIT");
        assert_eq!(
            cfg.youtrack.resolved_query(),
            "-Resolved AI Agent: Queued project: AUDIT tag: Audit-*"
        );
        // The prompt lives in the binary as a preset, so an image upgrade
        // updates it; a YAML override here would freeze it.
        assert!(
            cfg.youtrack.prompt.is_none(),
            "audit-run.yml must not carry a prompt override"
        );
        assert_eq!(cfg.youtrack.prompt_preset, PromptPreset::Audit);
        assert_eq!(
            action
                .native
                .as_ref()
                .and_then(|n| n.prompt_source())
                .map(|s| s.to_string())
                .as_deref(),
            Some("builtin:audit")
        );
        // Audit pull requests must merge so the Epic resolves and the gated
        // daily parent runs.
        assert!(cfg.youtrack.automerge.enabled);
        // No site-specific projects ship: an empty list files findings into
        // the triggering issue's own project, and an Epic must not wait on the
        // findings it filed elsewhere as its subtasks.
        assert!(cfg.youtrack.write_projects.is_empty());
        assert!(!cfg.youtrack.dependencies.block_cross_project);
        // The parent gate is what makes the daily summary run last, so it must
        // not be disabled here.
        assert!(cfg.youtrack.dependencies.enabled);
        // A parked per-target subtask must not hold the daily
        // parent Queued forever.
        assert!(cfg.youtrack.dependencies.settle_parked);
        // One audit at a time: the cost-control property.
        assert_eq!(action.concurrency.max_parallel, 1);

        let reserialized = serde_yaml::to_string(&action).unwrap();
        let reloaded = validate_str(&reserialized, "<roundtrip>").unwrap();
        assert_eq!(reloaded.action.native, action.native);
        assert_eq!(reloaded.action.kind, action.kind);
    }

    /// The two youtrack-kind actions partition queued issues instead of racing for
    /// them. Static half only: audit selects the audit project + `Audit-*`, the
    /// worker its exact complement. Checked for the shipped default (`AUDIT`) and
    /// for one non-default key, proving the partition holds by
    /// construction rather than by two independently hand-written literals.
    #[test]
    fn shipped_youtrack_actions_partition_audit_issues() {
        fn resolved_queries_of(audit_project: &str) -> (String, String) {
            fn resolved_query(raw: &str, path: &str, audit_project: &str) -> String {
                let raw = raw.replace(
                    "audit_project: AUDIT",
                    &format!("audit_project: {audit_project}"),
                );
                let loaded = validate_str(&raw, path).expect("shipped action valid");
                let Some(NativeConfig::Youtrack(cfg)) = loaded.action.native else {
                    panic!("expected youtrack native config in {path}");
                };
                assert_eq!(cfg.youtrack.audit_project, audit_project);
                cfg.youtrack.resolved_query()
            }
            let default_query = resolved_query(
                include_str!("../actions/youtrack.yml"),
                "actions/youtrack.yml",
                audit_project,
            );
            let audit_query = resolved_query(
                include_str!("../actions/audit-run.yml"),
                "actions/audit-run.yml",
                audit_project,
            );
            (default_query, audit_query)
        }

        for audit_project in ["AUDIT", "AUD2"] {
            let (default_query, audit_query) = resolved_queries_of(audit_project);

            assert!(
                audit_query.contains(&format!("project: {audit_project}"))
                    && audit_query.contains("tag: Audit-*"),
                "audit action must select {audit_project} issues tagged Audit-*, got {audit_query:?}"
            );
            assert!(
                !audit_query.contains(&format!("project: -{audit_project}"))
                    && !audit_query.contains("tag: -Audit-*"),
                "audit action must not negate its own selector, got {audit_query:?}"
            );
            assert!(
                default_query.starts_with(&format!("(project: -{audit_project} or tag: -Audit-*) and ")),
                "default action must select the exact complement of the audit selector, got {default_query:?}"
            );
            for q in [&default_query, &audit_query] {
                assert!(
                    !q.contains("-project:") && !q.contains("-tag:"),
                    "`-project:` / `-tag:` are YouTrack parse errors; negate the value instead, got {q:?}"
                );
                // The complement is only exact within the same queued, unresolved set.
                assert!(
                    q.contains("-Resolved AI Agent: Queued"),
                    "both actions must pin the same base set, got {q:?}"
                );
                assert!(
                    !q.contains("{{audit_project}}"),
                    "the placeholder must be fully resolved, got {q:?}"
                );
            }
            assert_ne!(default_query, audit_query);

            // Both queries name the project by the configured short name. `AUD`
            // is a legacy alias YouTrack still resolves but lists nowhere, so the
            // default case also guards against that literal creeping back in.
            // Takes the FIRST `project: ` clause of the query.
            fn project_value(q: &str) -> &str {
                q.split("project: ")
                    .nth(1)
                    .expect("query names a project")
                    .split_whitespace()
                    .next()
                    .expect("project clause carries a value")
                    .trim_start_matches('-')
            }
            for q in [&default_query, &audit_query] {
                assert_eq!(
                    project_value(q),
                    audit_project,
                    "name the audit project by the configured short name: {q:?}"
                );
            }
        }
    }

    /// The repo-access preflight now probes both scope categories the
    /// PR path uses, so the caveat that it tested repository read only (prose that
    /// stood in for the fix) must not come back in either the schema doc or the
    /// gather doc comment.
    #[test]
    fn preflight_docs_do_not_claim_the_probe_is_weaker_than_the_pr_path() {
        for (path, src) in [
            ("actions/SCHEMA.md", include_str!("../actions/SCHEMA.md")),
            ("src/native/youtrack.rs", include_str!("native/youtrack.rs")),
        ] {
            for needle in ["repository read only", "than the PR path needs"] {
                assert!(
                    !src.contains(needle),
                    "{path} still says the preflight is weaker than the PR path: {needle}"
                );
            }
        }
    }

    // ---- closed-issue-summary native config -------------------

    #[test]
    fn closed_issue_summary_native_parses_and_defaults() {
        let raw = "\
name: closed-issue-summary
kind: closed-issue-summary
native:
  projects: [CLAUDE, DELTA]
  window_days: 7
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        assert_eq!(loaded.action.kind, ActionKind::ClosedIssueSummary);
        let Some(NativeConfig::ClosedIssueSummary(cfg)) = loaded.action.native else {
            panic!("expected closed-issue-summary native config");
        };
        assert!(cfg.enabled);
        assert_eq!(
            cfg.projects,
            vec!["CLAUDE".to_string(), "DELTA".to_string()]
        );
        assert_eq!(cfg.window_days, 7);
        // Defaults: no parents, no query, subtask linkage, the parent's project.
        assert!(cfg.parents.is_empty());
        assert!(cfg.query.is_empty());
        assert_eq!(cfg.link_type, "subtask of");
        assert_eq!(cfg.custom_field, "AI Agent");
        assert_eq!(cfg.report_project, None);
        assert_eq!(cfg.max_listed_per_project, 100);
    }

    #[test]
    fn closed_issue_summary_native_overrides_and_rejects_unknown_keys() {
        let raw = "\
name: report
kind: closed-issue-summary
native:
  parents: [PROJ-100]
  projects: [CLAUDE]
  window_days: 14
  report_project: RPT
  link_type: relates
  max_listed_per_project: 5
";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        let Some(NativeConfig::ClosedIssueSummary(cfg)) = loaded.action.native else {
            panic!("expected closed-issue-summary native config");
        };
        assert_eq!(cfg.parents, vec!["PROJ-100".to_string()]);
        assert_eq!(cfg.window_days, 14);
        assert_eq!(cfg.report_project.as_deref(), Some("RPT"));
        assert_eq!(cfg.link_type, "relates");
        assert_eq!(cfg.max_listed_per_project, 5);

        let bad = "name: r\nkind: closed-issue-summary\nnative:\n  projects: [CLAUDE]\n  nope: 1\n";
        assert!(validate_str(bad, "<candidate>").is_err());
    }

    /// An action may pin a model in its `claude:` block, and the
    /// value round-trips unvalidated (any string the `claude` CLI accepts).
    #[test]
    fn claude_block_accepts_a_model() {
        let raw =
            "name: demo\ninput:\n  command: echo '[]'\nprompt: |\n  'hi'\nclaude:\n  model: opus\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        assert_eq!(loaded.action.claude.model.as_deref(), Some("opus"));

        // Absent stays absent, so the runner passes no `--model` flag.
        let raw = "name: demo\ninput:\n  command: echo '[]'\nprompt: |\n  'hi'\n";
        assert!(validate_str(raw, "<candidate>")
            .unwrap()
            .action
            .claude
            .model
            .is_none());
    }

    /// An action may pin an effort level the same way, and any
    /// string parses (a level added after this release must not fail the
    /// `deny_unknown_fields` loader).
    #[test]
    fn claude_block_accepts_an_effort() {
        let raw =
            "name: demo\ninput:\n  command: echo '[]'\nprompt: |\n  'hi'\nclaude:\n  effort: high\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        assert_eq!(loaded.action.claude.effort.as_deref(), Some("high"));

        let raw = "name: demo\ninput:\n  command: echo '[]'\nprompt: |\n  'hi'\nclaude:\n  effort: colossal\n";
        let loaded = validate_str(raw, "<candidate>").unwrap();
        assert_eq!(loaded.action.claude.effort.as_deref(), Some("colossal"));

        // Absent stays absent, so the runner passes no `--effort` flag.
        let raw = "name: demo\ninput:\n  command: echo '[]'\nprompt: |\n  'hi'\n";
        assert!(validate_str(raw, "<candidate>")
            .unwrap()
            .action
            .claude
            .effort
            .is_none());
    }

    /// The shipped `actions/closed-issue-summary.yml` loads, is recognized as a
    /// native closed-issue-summary action with no script-bearing fields, and
    /// round-trips through serialize -> parse unchanged.
    #[test]
    fn shipped_closed_issue_summary_action_is_native_and_round_trips() {
        const SHIPPED: &str = include_str!("../actions/closed-issue-summary.yml");
        let loaded = validate_str(SHIPPED, "actions/closed-issue-summary.yml")
            .expect("shipped action valid");
        let action = loaded.action;
        assert_eq!(action.name, "closed-issue-summary");
        assert_eq!(action.kind, ActionKind::ClosedIssueSummary);
        assert!(action.input.is_none());
        assert!(action.filter.is_none());
        assert!(action.pre.is_empty());
        assert!(action.prompt.is_none());
        assert!(action.post.is_empty());
        // A report run starts no agent session, so it configures no claude block.
        assert!(action.claude.allowed_tools.is_none());
        assert!(action.claude.permission_mode.is_none());
        let Some(NativeConfig::ClosedIssueSummary(cfg)) = &action.native else {
            panic!("expected closed-issue-summary native config");
        };
        assert!(!cfg.projects.is_empty(), "the reporter needs projects");
        let reserialized = serde_yaml::to_string(&action).unwrap();
        let reloaded = validate_str(&reserialized, "<roundtrip>").unwrap();
        assert_eq!(reloaded.action.native, action.native);
        assert_eq!(reloaded.action.kind, action.kind);
    }

    /// `env` and `secrets` load on a scripted action, and are
    /// refused on a native kind, with a bad name, or twice for one variable.
    #[test]
    fn env_and_secrets_blocks_are_scripted_only_and_checked() {
        let scripted =
            |extra: &str| format!("name: a\ninput:\n  command: \"[]\"\nprompt: \"x\"\n{extra}");
        let ok = validate_str(
            &scripted("env:\n  SITE: x\nsecrets:\n  TOKEN: my-token\n"),
            "t",
        )
        .expect("valid");
        assert_eq!(ok.action.env["SITE"], "x");
        assert_eq!(ok.action.secrets["TOKEN"], "my-token");

        for (extra, field) in [
            ("env:\n  bad-name: x\n", "env"),
            ("secrets:\n  1TOKEN: x\n", "secrets"),
            ("secrets:\n  TOKEN: \"\"\n", "secrets"),
            ("env:\n  X: a\nsecrets:\n  X: b\n", "secrets"),
        ] {
            let err = validate_str(&scripted(extra), "t").unwrap_err();
            assert!(
                matches!(&err, Error::ActionInvalidField { field: f, .. } if f == field),
                "{extra}: {err:?}"
            );
        }

        let native =
            "name: n\nkind: closed-issue-summary\nnative:\n  projects: [A]\nsecrets:\n  T: s\n";
        let err = validate_str(native, "t").unwrap_err();
        assert!(
            matches!(&err, Error::ActionInvalidField { field, .. } if field == "secrets"),
            "{err:?}"
        );
    }

    /// The example `actions/examples/release-notes.yml`: a scripted weekly
    /// action, one job per ISO week that never repeats, and a claude block that
    /// can only read the releases and write the draft.
    #[test]
    fn shipped_release_notes_action_is_scripted_and_weekly() {
        const SHIPPED: &str = include_str!("../actions/examples/release-notes.yml");
        let loaded = validate_str(SHIPPED, "actions/examples/release-notes.yml")
            .expect("shipped action valid");
        let action = loaded.action;
        assert_eq!(action.name, "release-notes");
        assert_eq!(action.kind, ActionKind::Scripted);
        assert!(action.native.is_none());
        assert!(action.input.is_some());
        assert!(action.prompt.is_some());
        assert_eq!(action.pre.len(), 1);
        assert_eq!(action.post.len(), 1);
        assert_eq!(action.dedup_key.as_deref(), Some("week"));
        assert_eq!(action.limits.max_attempts_per_key, Some(1));
        assert_eq!(action.claude.allowed_tools.as_deref(), Some("Read,Write"));
        assert_eq!(action.env["NEWSLETTER_LIST"], "your-list-slug");
        assert_eq!(action.env["RELEASE_NOTES_TARGET"], "storefront-blog");
        assert_eq!(action.env["BLOG_URL"], "https://blog.example.com");
        assert_eq!(action.env["BLOG_CONTENT_TYPE"], "article");
        assert_eq!(
            action.secrets["NEWSLETTER_API_TOKEN"],
            "newsletter-api-token"
        );
        assert_eq!(
            action.secrets["STOREFRONT_BLOG_TOKEN"],
            "storefront-blog-token"
        );
        let post = action.post[0].code();
        assert!(post.contains("/api/v1/content"), "{post}");
        assert!(post.contains("/api/v1/editions"), "{post}");
        for call in ["/send", "/schedule", "/publish"] {
            assert!(!post.contains(call), "post must never call {call}");
        }
        let schedule = action.schedule.as_ref().expect("scheduled");
        assert_eq!(schedule.kind, ScheduleKind::Cron);
        crate::scheduler::parse_schedule(schedule).expect("cron spec parses");
    }

    const BLOG_NEWSLETTER: &str = include_str!("../actions/examples/blog-newsletter.yml");

    /// The example `actions/examples/blog-newsletter.yml`: one job per
    /// feed guid that never repeats, and a post step that drafts a summary plus link and asks
    /// for review only.
    #[test]
    fn shipped_blog_newsletter_action_is_scripted_and_per_post() {
        let loaded = validate_str(BLOG_NEWSLETTER, "actions/examples/blog-newsletter.yml")
            .expect("shipped action valid");
        let action = loaded.action;
        assert_eq!(action.name, "blog-newsletter");
        assert_eq!(action.kind, ActionKind::Scripted);
        assert!(action.native.is_none());
        assert!(action.input.is_some());
        assert!(action.prompt.is_some());
        assert_eq!(action.pre.len(), 1);
        assert_eq!(action.post.len(), 1);
        assert_eq!(action.dedup_key.as_deref(), Some("guid"));
        // Retries a transient failure; the filter keeps an overlapping run from drafting twice.
        assert_eq!(action.limits.max_attempts_per_key, Some(3));
        assert!(action.filter.is_some());
        assert_eq!(action.claude.allowed_tools.as_deref(), Some("Read,Write"));
        assert_eq!(action.env["NEWSLETTER_LIST"], "your-list-slug");
        assert_eq!(
            action.secrets["NEWSLETTER_API_TOKEN"],
            "newsletter-api-token"
        );
        let post = action.post[0].code();
        assert!(post.contains("/api/v1/editions"), "{post}");
        assert!(post.contains("/review"), "{post}");
        // Summary plus link only: no image is added to the body.
        assert!(post.contains("[Read the full post]"), "{post}");
        // The only "![" allowed is the guard that rejects an image in the summary.
        for line in post.lines().filter(|l| l.contains("![")) {
            assert!(line.contains("body_md has an image"), "{line}");
        }
        for call in ["/send", "/schedule"] {
            assert!(!post.contains(call), "post must never call {call}");
        }
        let schedule = action.schedule.as_ref().expect("scheduled");
        assert_eq!(schedule.kind, ScheduleKind::Interval);
        crate::scheduler::parse_schedule(schedule).expect("interval spec parses");
    }

    /// Serves `body` for every request until the test process ends.
    fn serve_feed(body: std::sync::Arc<std::sync::Mutex<String>>) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let feed = body.lock().unwrap().clone();
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/rss+xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{feed}",
                    feed.len()
                );
            }
        });
        format!("http://{addr}/blog/feed.xml")
    }

    fn feed_with(guids: &[&str]) -> String {
        let items: String = guids
            .iter()
            .map(|g| {
                // p4 has no summary, so its item carries no `description`.
                let summary = if *g == "p4" {
                    String::new()
                } else {
                    format!("<description>About {g}</description>")
                };
                format!(
                    "<item><title>Post {g}</title><link>https://blog.test/blog/{g}</link>\
                     <guid isPermaLink=\"false\">{g}</guid>{summary}\
                     <dc:creator>Ann</dc:creator><category>News</category>\
                     <enclosure url=\"https://blog.test/{g}.png\" length=\"1\" type=\"image/png\"/></item>"
                )
            })
            .collect();
        format!(
            "<?xml version=\"1.0\"?><rss version=\"2.0\" xmlns:dc=\"http://purl.org/dc/elements/1.1/\">\
             <channel><title>Blog</title><link>https://blog.test/blog</link><description>d</description>\
             {items}</channel></rss>"
        )
    }

    /// True when `nu` runs. Where `CI` is set (Forgejo Actions sets `CI=true`) a missing
    /// `nu` fails the test instead of skipping it.
    fn nu_available() -> bool {
        let ok = std::process::Command::new("nu")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success());
        if !ok {
            assert!(
                std::env::var_os("CI").is_none(),
                "nu is not on PATH; CI must run the nu-based tests"
            );
            eprintln!("skipped: nu is not on PATH");
        }
        ok
    }

    /// The env every blog-newsletter snippet expects, with the placeholders replaced.
    fn blog_newsletter_env(feed_url: &str, newsletter_url: &str) -> Vec<(&'static str, String)> {
        vec![
            ("BLOG_FEED_URL", feed_url.to_string()),
            ("NEWSLETTER_URL", newsletter_url.to_string()),
            ("NEWSLETTER_LIST", "news".to_string()),
            ("BLOG_NAME", "Test Blog".to_string()),
            ("SENDER_NAME", "Test Co".to_string()),
            ("NEWSLETTER_API_TOKEN", "tok".to_string()),
        ]
    }

    /// Run the example's real `pre` step against a page served locally, with
    /// `$job` and `$workdir` bound as the runner binds them, and return the
    /// saved `post.html` (or the step's stderr when it fails).
    fn run_blog_newsletter_pre(page: String) -> std::result::Result<String, String> {
        let action = validate_str(BLOG_NEWSLETTER, "t").unwrap().action;
        let pre = action.pre[0].code().to_string();
        let dir = tempfile::tempdir().unwrap();
        let url = serve_feed(std::sync::Arc::new(std::sync::Mutex::new(page)));
        let job = dir.path().join("job.json");
        std::fs::write(&job, serde_json::json!({ "link": url }).to_string()).unwrap();
        let script = dir.path().join("pre.nu");
        std::fs::write(
            &script,
            format!(
                "let job = (open --raw '{}' | from json)\nlet workdir = '{}'\n{pre}",
                job.display(),
                dir.path().display()
            ),
        )
        .unwrap();
        let out = std::process::Command::new("nu")
            .arg(&script)
            .envs(blog_newsletter_env(
                "https://blog.test/feed.xml",
                "https://news.test",
            ))
            .output()
            .unwrap();
        if !out.status.success() {
            return Err(String::from_utf8_lossy(&out.stderr).into_owned());
        }
        Ok(std::fs::read_to_string(dir.path().join("post.html")).unwrap())
    }

    /// A page with every tag the `pre` step drops, plus `filler` bytes of
    /// plain article text in the middle.
    fn newsletter_page(filler: usize) -> String {
        format!(
            "<html><head><style>p {{ color: red }}</style><script src=\"a.js\"></script>\
             <SCRIPT type=\"module\">let x = '</div>';</SCRIPT></head><body>\
             <!-- a\ncomment --><article><p>Keep this.</p>{}\
             <svg viewBox=\"0 0 1 1\"><path d=\"M0\"/></svg>\
             <noscript>no js</noscript><template><p>t</p></template>\
             <p>Scripted words stay.</p></article></body></html>",
            "a".repeat(filler)
        )
    }

    /// A post page of 4 MB passes the `pre` step with its scripts, styles,
    /// svg, noscript, template and comments removed (one back-referencing
    /// expression used to stop nu with `BacktrackLimitExceeded` from about
    /// 900 KB), and a small page gives the same result as before.
    #[test]
    fn blog_newsletter_pre_strips_tags_from_small_and_4_mb_pages() {
        if !nu_available() {
            return;
        }
        let small = run_blog_newsletter_pre(newsletter_page(10)).unwrap();
        assert_eq!(
            small,
            format!(
                "<html><head></head><body><article><p>Keep this.</p>{}\
                 <p>Scripted words stay.</p></article></body></html>",
                "a".repeat(10)
            )
        );
        let large = run_blog_newsletter_pre(newsletter_page(4 * 1024 * 1024))
            .unwrap_or_else(|e| panic!("a 4 MB page must pass the pre step: {e}"));
        for gone in [
            "<script",
            "<SCRIPT",
            "<style",
            "<svg",
            "<noscript",
            "<template",
            "<!--",
        ] {
            assert!(!large.contains(gone), "{gone} survived");
        }
        assert!(large.contains("<p>Keep this.</p>") && large.contains("Scripted words stay."));
    }

    /// The first run only seeds the seen file; later runs yield each new guid
    /// once, oldest first, and a guid the post step recorded never comes back.
    /// Runs the real `input.command` through `nu`.
    #[test]
    fn blog_newsletter_input_seeds_then_yields_each_new_guid_once() {
        if !nu_available() {
            return;
        }
        let action = validate_str(BLOG_NEWSLETTER, "t").unwrap().action;
        let command = action.input.as_ref().unwrap().command.code().to_string();
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("input.nu");
        std::fs::write(&script, command).unwrap();
        let data = dir.path().join("data");
        let body = std::sync::Arc::new(std::sync::Mutex::new(feed_with(&["p2", "p1"])));
        let url = serve_feed(body.clone());
        let run = |feed_url: &str| {
            let out = std::process::Command::new("nu")
                .arg(&script)
                .envs(blog_newsletter_env(feed_url, "https://news.test"))
                .env("CLAUDE_RUN_DATA_DIR", &data)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
            let jobs: Option<Vec<serde_json::Value>> = out
                .status
                .success()
                .then(|| serde_json::from_slice(&out.stdout).expect("a JSON array"));
            (jobs, stderr)
        };
        let guids = |jobs: &[serde_json::Value]| -> Vec<String> {
            jobs.iter()
                .map(|j| j["guid"].as_str().unwrap().to_string())
                .collect()
        };

        let (jobs, stderr) = run("https://blog.example.com/blog/feed.xml");
        assert!(jobs.is_none(), "placeholders must stop the run");
        assert!(stderr.contains("replace the placeholders"), "{stderr}");

        let (jobs, stderr) = run(&url);
        assert_eq!(
            jobs.as_deref(),
            Some(&[][..]),
            "first run drafts nothing: {stderr}"
        );
        let host = url.split('/').nth(2).unwrap().split(':').next().unwrap();
        let seen_file = data
            .join("blog-newsletter")
            .join(format!("{host}--news.test.seen"));
        let seen = std::fs::read_to_string(&seen_file).unwrap();
        let mut lines = seen.lines();
        assert!(lines.next().unwrap().starts_with("# seeded "), "{seen}");
        assert_eq!(lines.collect::<Vec<_>>(), ["p2", "p1"]);

        let (jobs, stderr) = run(&url);
        assert_eq!(jobs.as_deref(), Some(&[][..]), "{stderr}");

        *body.lock().unwrap() = feed_with(&["p4", "p3", "p2", "p1"]);
        let (jobs, stderr) = run(&url);
        let jobs = jobs.unwrap_or_else(|| panic!("{stderr}"));
        assert_eq!(guids(&jobs), ["p3", "p4"], "oldest first");
        assert_eq!(jobs[0]["link"], "https://blog.test/blog/p3");
        assert_eq!(jobs[0]["author"], "Ann");
        assert_eq!(jobs[0]["categories"], serde_json::json!(["News"]));
        assert!(
            jobs[0].get("cover").is_none(),
            "the email carries no cover image"
        );
        assert_eq!(jobs[0]["summary"], "About p3");
        assert_eq!(
            jobs[1]["summary"], "",
            "a missing description is an empty summary"
        );

        // What the post step does once a job ran, draft or not.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&seen_file)
            .unwrap();
        std::io::Write::write_all(&mut f, b"p3\n").unwrap();
        let (jobs, stderr) = run(&url);
        assert_eq!(guids(&jobs.unwrap_or_else(|| panic!("{stderr}"))), ["p4"]);

        // At most 5 jobs per check, oldest first; the rest wait and are logged.
        *body.lock().unwrap() = feed_with(&[
            "q7", "q6", "q5", "q4", "q3", "q2", "q1", "p4", "p3", "p2", "p1",
        ]);
        let (jobs, stderr) = run(&url);
        let jobs = jobs.unwrap_or_else(|| panic!("{stderr}"));
        assert_eq!(guids(&jobs), ["p4", "q1", "q2", "q3", "q4"]);
        assert!(stderr.contains("drafting the oldest 5"), "{stderr}");
    }

    /// A placeholder list or a missing token stops the input before any job
    /// or seen file exists.
    #[test]
    fn blog_newsletter_input_refuses_placeholders_and_a_missing_token() {
        if !nu_available() {
            return;
        }
        let action = validate_str(BLOG_NEWSLETTER, "t").unwrap().action;
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("input.nu");
        std::fs::write(&script, action.input.as_ref().unwrap().command.code()).unwrap();
        let data = dir.path().join("data");
        let url = serve_feed(std::sync::Arc::new(std::sync::Mutex::new(feed_with(&[
            "p1",
        ]))));
        for (var, value, said) in [
            ("NEWSLETTER_LIST", "your-list-slug", "NEWSLETTER_LIST"),
            ("BLOG_NAME", "Your Blog", "BLOG_NAME"),
            ("NEWSLETTER_API_TOKEN", "", "newsletter-api-token"),
        ] {
            let out = std::process::Command::new("nu")
                .arg(&script)
                .envs(blog_newsletter_env(&url, "https://news.test"))
                .env(var, value)
                .env("CLAUDE_RUN_DATA_DIR", &data)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(!out.status.success(), "{var} must stop the run");
            assert!(stderr.contains(said), "{var}: {stderr}");
        }
        assert!(
            !data.exists(),
            "no seen file before the placeholders are replaced"
        );
    }

    /// One request a stub newsletter API saw: `METHOD path` and the body.
    type Seen = std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>;

    /// Answers `METHOD path` with the status and body of the matching route, 404 otherwise,
    /// and records every request.
    fn serve_api(routes: &[(&str, u16, &str)]) -> (String, Seen) {
        use std::io::{BufRead, Read, Write};
        let routes: Vec<(String, u16, String)> = routes
            .iter()
            .map(|(r, s, b)| (r.to_string(), *s, b.to_string()))
            .collect();
        let seen: Seen = Default::default();
        let log = seen.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut reader = std::io::BufReader::new(stream);
                let mut line = String::new();
                if reader.read_line(&mut line).is_err() {
                    continue;
                }
                let mut parts = line.split_whitespace();
                let route = format!(
                    "{} {}",
                    parts.next().unwrap_or(""),
                    parts.next().unwrap_or("")
                );
                let mut len = 0usize;
                loop {
                    let mut header = String::new();
                    if reader.read_line(&mut header).unwrap_or(0) == 0 || header == "\r\n" {
                        break;
                    }
                    if let Some((k, v)) = header.split_once(':') {
                        if k.eq_ignore_ascii_case("content-length") {
                            len = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                let mut body = vec![0u8; len];
                let _ = reader.read_exact(&mut body);
                log.lock()
                    .unwrap()
                    .push((route.clone(), String::from_utf8_lossy(&body).into_owned()));
                let (status, out) = routes
                    .iter()
                    .find(|(r, _, _)| *r == route)
                    .map(|(_, s, b)| (*s, b.clone()))
                    .unwrap_or((404, "not found".to_string()));
                let kind = if out.starts_with('{') || out.starts_with('[') {
                    "application/json"
                } else {
                    "text/plain"
                };
                let mut stream = reader.into_inner();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}",
                    out.len()
                );
            }
        });
        (format!("http://{addr}"), seen)
    }

    /// What one run of the blog-newsletter post step left behind.
    struct PostRun {
        ok: bool,
        stdout: String,
        stderr: String,
        seen: String,
        failed: String,
    }

    /// Runs the real post step through `nu` with the runner's binding prelude, for the job
    /// `p1` and Claude's `edition` (None: no edition.json).
    fn run_blog_post(api: &str, edition: Option<&str>, claude_ok: bool) -> PostRun {
        let action = validate_str(BLOG_NEWSLETTER, "t").unwrap().action;
        let dir = tempfile::tempdir().unwrap();
        let workdir = dir.path().join("work");
        std::fs::create_dir_all(&workdir).unwrap();
        if let Some(e) = edition {
            std::fs::write(workdir.join("edition.json"), e).unwrap();
        }
        let claude_result = if claude_ok {
            serde_json::json!({"ok": true, "summary": "done", "error": "", "cost": 0.0})
        } else {
            serde_json::json!({"ok": false, "summary": "boom", "error": "claude exited 1", "cost": 0.0})
        };
        let bindings = [
            (
                "job",
                serde_json::json!({"guid": "p1", "title": "Post p1", "link": "https://blog.test/blog/p 1(x)"}),
            ),
            ("workdir", serde_json::json!(workdir.display().to_string())),
            ("claude_result", claude_result),
        ];
        let mut script = String::new();
        for (name, value) in &bindings {
            let path = dir.path().join(format!("binding-{name}.json"));
            std::fs::write(&path, value.to_string()).unwrap();
            script.push_str(&format!(
                "let {name} = (open --raw '{}' | from json)\n",
                path.display()
            ));
        }
        script.push_str(action.post[0].code());
        let script_path = dir.path().join("post.nu");
        std::fs::write(&script_path, script).unwrap();
        let data = dir.path().join("data");
        let out = std::process::Command::new("nu")
            .arg(&script_path)
            .envs(blog_newsletter_env(
                "https://blog.test/blog/newsletter.xml",
                api,
            ))
            .env("CLAUDE_RUN_DATA_DIR", &data)
            .output()
            .unwrap();
        let state = |ext: &str| {
            std::fs::read_to_string(
                data.join("blog-newsletter")
                    .join(format!("blog.test--127.0.0.1.{ext}")),
            )
            .unwrap_or_default()
        };
        PostRun {
            ok: out.status.success(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            seen: state("seen"),
            failed: state("failed"),
        }
    }

    const GOOD_EDITION: &str = r#"{"subject": "", "preview_text": "What changed.", "body_md": "A short note on p1.\nIt says what p1 covers."}"#;

    /// A 201 marks the post seen and asks for review; an empty subject falls
    /// back to the title, and the link is percent-encoded.
    #[test]
    fn blog_newsletter_post_drafts_then_asks_for_review() {
        if !nu_available() {
            return;
        }
        let (api, requests) = serve_api(&[
            ("POST /api/v1/editions", 201, r#"{"id": 42}"#),
            ("POST /api/v1/editions/42/review", 200, "{}"),
        ]);
        let run = run_blog_post(&api, Some(GOOD_EDITION), true);
        assert!(run.ok, "{}", run.stderr);
        assert!(
            run.stdout.contains("edition 42 is in review"),
            "{}",
            run.stdout
        );
        assert_eq!(run.seen, "p1\n");
        let requests = requests.lock().unwrap();
        let routes: Vec<&str> = requests.iter().map(|(r, _)| r.as_str()).collect();
        assert_eq!(
            routes,
            ["POST /api/v1/editions", "POST /api/v1/editions/42/review"]
        );
        let draft: serde_json::Value = serde_json::from_str(&requests[0].1).unwrap();
        assert_eq!(draft["list"], "news");
        assert_eq!(
            draft["subject"], "Post p1",
            "empty subject falls back to the title"
        );
        assert_eq!(draft["preview_text"], "What changed.");
        assert_eq!(
            draft["body_md"],
            "A short note on p1. It says what p1 covers.\n\n[Read the full post](https://blog.test/blog/p%201%28x%29)"
        );
    }

    /// A newsletter system without the review call keeps the draft, and the job
    /// still counts as done.
    #[test]
    fn blog_newsletter_post_tolerates_a_missing_review_call() {
        if !nu_available() {
            return;
        }
        let (api, _) = serve_api(&[("POST /api/v1/editions", 201, r#"{"id": 7}"#)]);
        let run = run_blog_post(&api, Some(GOOD_EDITION), true);
        assert!(run.ok, "{}", run.stderr);
        assert!(
            run.stderr.contains("edition 7 stays a draft"),
            "{}",
            run.stderr
        );
        assert_eq!(run.seen, "p1\n");
    }

    /// A refused draft leaves the guid unseen, so a later check retries it, and
    /// records the failed attempt.
    #[test]
    fn blog_newsletter_post_failure_leaves_the_guid_unseen() {
        if !nu_available() {
            return;
        }
        let (api, _) = serve_api(&[("POST /api/v1/editions", 500, r#"{"error": "down"}"#)]);
        let run = run_blog_post(&api, Some(GOOD_EDITION), true);
        assert!(!run.ok);
        assert!(run.stderr.contains("answered 500"), "{}", run.stderr);
        assert!(run.stderr.contains("Attempt 1 of 3"), "{}", run.stderr);
        assert_eq!(run.seen, "");
        assert_eq!(run.failed, "p1\n");
    }

    /// Output that breaks the summary rules posts nothing and stays unseen; a
    /// failed claude run does the same; a deliberate skip marks the post seen.
    #[test]
    fn blog_newsletter_post_refuses_invalid_model_output() {
        if !nu_available() {
            return;
        }
        let (api, requests) = serve_api(&[("POST /api/v1/editions", 201, r#"{"id": 1}"#)]);
        for (edition, said) in [
            (r#"{"subject": "S", "body_md": ""}"#, "body_md is empty"),
            (
                r#"{"subject": "S", "body_md": "One.\n\nTwo."}"#,
                "blank line",
            ),
            (
                r#"{"subject": "S", "body_md": "See https://x.test"}"#,
                "URL",
            ),
            (r#"{"subject": "S", "body_md": "A ![cat](c.png)"}"#, "image"),
            (r#"{"subject": "S", "body_md": "<b>Hi</b>"}"#, "`<`"),
            (
                r#"{"subject": 5, "body_md": "Fine."}"#,
                "subject is not a string",
            ),
            ("not json", "edition.json is not"),
        ] {
            let run = run_blog_post(&api, Some(edition), true);
            assert!(!run.ok, "{edition}");
            assert!(run.stderr.contains(said), "{edition}: {}", run.stderr);
            assert_eq!(run.seen, "", "{edition}");
        }
        let long = format!(r#"{{"subject": "S", "body_md": "{}"}}"#, "a".repeat(600));
        let run = run_blog_post(&api, Some(&long), true);
        assert!(run.stderr.contains("not under 600"), "{}", run.stderr);
        let run = run_blog_post(&api, Some(GOOD_EDITION), false);
        assert!(!run.ok);
        assert!(run.stderr.contains("claude exited 1"), "{}", run.stderr);
        assert_eq!(run.seen, "");
        assert!(requests.lock().unwrap().is_empty(), "nothing is posted");

        let run = run_blog_post(
            &api,
            Some(r#"{"skip": true, "reason": "login wall"}"#),
            true,
        );
        assert!(run.ok, "{}", run.stderr);
        assert_eq!(run.seen, "p1\n");
        assert!(requests.lock().unwrap().is_empty(), "a skip posts nothing");
    }

    const RELEASE_NOTES: &str = include_str!("../actions/examples/release-notes.yml");

    /// The env every release-notes snippet expects, with the placeholders replaced.
    fn release_notes_env(
        target: &str,
        blog_url: &str,
        newsletter_url: &str,
    ) -> Vec<(&'static str, String)> {
        vec![
            ("RELEASE_NOTES_TARGET", target.to_string()),
            ("FORGE_HOST", "forge.test".to_string()),
            ("RELEASE_SOURCES", "a/b = App".to_string()),
            ("PRODUCT_NOTES", "App: an app.".to_string()),
            ("SENDER_NAME", "Test Co".to_string()),
            ("BLOG_URL", blog_url.to_string()),
            ("BLOG_CONTENT_TYPE", "article".to_string()),
            ("NEWSLETTER_URL", newsletter_url.to_string()),
            ("NEWSLETTER_LIST", "news".to_string()),
            ("DRAFT_ANY_DAY", "false".to_string()),
            ("STOREFRONT_BLOG_TOKEN", "blog-secret-value".to_string()),
            ("NEWSLETTER_API_TOKEN", "news-secret-value".to_string()),
        ]
    }

    /// An unknown target, a placeholder the chosen target needs, or that target's missing
    /// token stops the input before any state exists; the other target's settings are not
    /// checked. Runs the real `input.command` through `nu`.
    #[test]
    fn release_notes_input_checks_only_what_the_target_needs() {
        if !nu_available() {
            return;
        }
        let action = validate_str(RELEASE_NOTES, "t").unwrap().action;
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("input.nu");
        std::fs::write(&script, action.input.as_ref().unwrap().command.code()).unwrap();
        let data = dir.path().join("data");
        // (env overrides, stderr must say, stderr must not say)
        type Case<'a> = (&'a [(&'a str, &'a str)], &'a str, &'a str);
        let cases: &[Case] = &[
            (
                &[("RELEASE_NOTES_TARGET", "mirzam")],
                "RELEASE_NOTES_TARGET is `mirzam`",
                "placeholders",
            ),
            (
                &[("FORGE_HOST", "forge.example.com")],
                "FORGE_HOST",
                "BLOG_URL",
            ),
            (
                &[
                    ("BLOG_URL", "https://blog.example.com"),
                    ("NEWSLETTER_URL", "https://news.example.com"),
                    ("NEWSLETTER_LIST", "your-list-slug"),
                ],
                "BLOG_URL",
                "NEWSLETTER",
            ),
            (
                &[
                    ("RELEASE_NOTES_TARGET", "newsletter"),
                    ("NEWSLETTER_URL", "https://news.example.com"),
                    ("BLOG_URL", "https://blog.example.com"),
                ],
                "NEWSLETTER_URL",
                "BLOG_URL",
            ),
            (
                &[
                    ("RELEASE_NOTES_TARGET", "newsletter"),
                    ("NEWSLETTER_LIST", "your-list-slug"),
                ],
                "NEWSLETTER_LIST",
                "BLOG_URL",
            ),
            (
                &[("STOREFRONT_BLOG_TOKEN", ""), ("NEWSLETTER_API_TOKEN", "")],
                "storefront-blog-token",
                "newsletter-api-token",
            ),
            (
                &[
                    ("RELEASE_NOTES_TARGET", "newsletter"),
                    ("NEWSLETTER_API_TOKEN", ""),
                    ("STOREFRONT_BLOG_TOKEN", ""),
                ],
                "newsletter-api-token",
                "storefront-blog-token",
            ),
        ];
        for (overrides, said, unsaid) in cases {
            let out = std::process::Command::new("nu")
                .arg(&script)
                .envs(release_notes_env(
                    "storefront-blog",
                    "https://blog.test",
                    "https://news.test",
                ))
                .envs(
                    overrides
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string())),
                )
                .env("CLAUDE_RUN_DATA_DIR", &data)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(!out.status.success(), "{overrides:?} must stop the run");
            assert!(stderr.contains(said), "{overrides:?}: {stderr}");
            assert!(!stderr.contains(unsaid), "{overrides:?}: {stderr}");
        }
        assert!(!data.exists(), "no marker before the settings are yours");
    }

    /// What one run of the release-notes post step left behind.
    struct ReleasePost {
        ok: bool,
        stdout: String,
        stderr: String,
        marker: String,
    }

    const OLD_MARKER: &str = "2026-11-30T09:00:00+00:00";
    const GATHERED_AT: &str = "2026-12-07T09:00:00+00:00";

    /// Runs the real post step through `nu` with the runner's binding prelude, for week
    /// 2026-W50 and Claude's output `file` (name, content). The target's marker starts at
    /// `OLD_MARKER`; both URLs point at `api`.
    fn run_release_post(target: &str, api: &str, file: Option<(&str, &str)>) -> ReleasePost {
        let action = validate_str(RELEASE_NOTES, "t").unwrap().action;
        let dir = tempfile::tempdir().unwrap();
        let workdir = dir.path().join("work");
        std::fs::create_dir_all(&workdir).unwrap();
        if let Some((name, content)) = file {
            std::fs::write(workdir.join(name), content).unwrap();
        }
        let bindings = [
            (
                "job",
                serde_json::json!({"week": "2026-W50", "target": target, "gathered_at": GATHERED_AT, "releases": []}),
            ),
            ("workdir", serde_json::json!(workdir.display().to_string())),
            (
                "claude_result",
                serde_json::json!({"ok": true, "summary": "done", "error": "", "cost": 0.0}),
            ),
        ];
        let mut script = String::new();
        for (name, value) in &bindings {
            let path = dir.path().join(format!("binding-{name}.json"));
            std::fs::write(&path, value.to_string()).unwrap();
            script.push_str(&format!(
                "let {name} = (open --raw '{}' | from json)\n",
                path.display()
            ));
        }
        script.push_str(action.post[0].code());
        let script_path = dir.path().join("post.nu");
        std::fs::write(&script_path, script).unwrap();
        let data = dir.path().join("data");
        let marker = data.join("release-notes").join("127.0.0.1.last-draft");
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
        std::fs::write(&marker, OLD_MARKER).unwrap();
        let out = std::process::Command::new("nu")
            .arg(&script_path)
            .envs(release_notes_env(target, api, api))
            .env("CLAUDE_RUN_DATA_DIR", &data)
            .output()
            .unwrap();
        ReleasePost {
            ok: out.status.success(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            marker: std::fs::read_to_string(&marker).unwrap_or_default(),
        }
    }

    const GOOD_POST: &str = r###"{"title": "Search finds results as you type", "summary": "Results now  appear while you type.", "body_html": "<h2>App</h2><ul><li><strong>Faster search</strong>: results appear as you type.</li></ul>"}"###;
    const ARTICLE_TYPES: &str =
        r#"[{"id": "ct-page", "slug": "page"}, {"id": "ct-article", "slug": "article"}]"#;

    /// The blog target looks up the `article` type, then creates one AI-drafted post with
    /// exactly the fields the storefront accepts and no `status`, prints its admin URL and
    /// moves the marker. The token is never printed.
    #[test]
    fn release_notes_blog_post_drafts_an_ai_announcement() {
        if !nu_available() {
            return;
        }
        let (api, requests) = serve_api(&[
            ("GET /api/v1/content-types", 200, ARTICLE_TYPES),
            (
                "POST /api/v1/content",
                200,
                r#"{"id": "post-9", "title": "x"}"#,
            ),
        ]);
        let run = run_release_post("storefront-blog", &api, Some(("post.json", GOOD_POST)));
        assert!(run.ok, "{}", run.stderr);
        let said = format!(
            "draft post post-9 created: {api}/manage/posts/post-9 (Search finds results as you type)"
        );
        assert!(run.stdout.contains(&said), "{}", run.stdout);
        assert_eq!(run.marker, GATHERED_AT);
        for out in [&run.stdout, &run.stderr] {
            assert!(!out.contains("blog-secret-value"), "token printed: {out}");
        }
        let requests = requests.lock().unwrap();
        let routes: Vec<&str> = requests.iter().map(|(r, _)| r.as_str()).collect();
        assert_eq!(
            routes,
            ["GET /api/v1/content-types", "POST /api/v1/content"]
        );
        let sent: serde_json::Value = serde_json::from_str(&requests[1].1).unwrap();
        let mut keys: Vec<&str> = sent
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "content_type_id",
                "data",
                "newsletter",
                "provenance",
                "provenance_note",
                "slug",
                "summary",
                "tags",
                "title",
            ],
            "no `status`: an AI post waits as a draft for review"
        );
        assert_eq!(sent["content_type_id"], "ct-article");
        assert_eq!(sent["title"], "Search finds results as you type");
        assert_eq!(sent["slug"], "release-notes-2026-w50");
        assert_eq!(sent["summary"], "Results now appear while you type.");
        assert_eq!(
            sent["data"],
            serde_json::json!({"body": "<h2>App</h2><ul><li><strong>Faster search</strong>: results appear as you type.</li></ul>"})
        );
        assert_eq!(sent["newsletter"], true);
        assert_eq!(sent["provenance"], "ai");
        assert_eq!(
            sent["provenance_note"],
            "release-notes action, week 2026-W50"
        );
        assert_eq!(
            sent["tags"],
            serde_json::json!([{"slug": "announcement", "name": "Announcement"}])
        );
    }

    /// A blog without the `article` content type creates nothing and keeps the marker.
    #[test]
    fn release_notes_blog_post_needs_the_article_type() {
        if !nu_available() {
            return;
        }
        let (api, requests) = serve_api(&[
            (
                "GET /api/v1/content-types",
                200,
                r#"[{"id": "ct-page", "slug": "page"}]"#,
            ),
            ("POST /api/v1/content", 200, r#"{"id": "post-9"}"#),
        ]);
        let run = run_release_post("storefront-blog", &api, Some(("post.json", GOOD_POST)));
        assert!(!run.ok);
        assert!(
            run.stderr
                .contains("no draft: the blog has no `article` content type"),
            "{}",
            run.stderr
        );
        assert_eq!(run.marker, OLD_MARKER);
        let requests = requests.lock().unwrap();
        let routes: Vec<&str> = requests.iter().map(|(r, _)| r.as_str()).collect();
        assert_eq!(routes, ["GET /api/v1/content-types"]);
    }

    /// A slug the blog already has (409, or an error naming a duplicate slug) means the
    /// week is drafted: no error, and the marker moves.
    #[test]
    fn release_notes_blog_post_treats_a_duplicate_slug_as_drafted() {
        if !nu_available() {
            return;
        }
        for (status, body) in [
            (409, r#"{"error": "conflict"}"#),
            (
                500,
                r#"{"error": "duplicate key value violates unique constraint \"content_site_id_content_type_id_slug_key\""}"#,
            ),
        ] {
            let (api, _) = serve_api(&[
                ("GET /api/v1/content-types", 200, ARTICLE_TYPES),
                ("POST /api/v1/content", status, body),
            ]);
            let run = run_release_post("storefront-blog", &api, Some(("post.json", GOOD_POST)));
            assert!(run.ok, "{status}: {}", run.stderr);
            assert!(
                run.stdout.contains("already drafted for 2026-W50"),
                "{status}: {}",
                run.stdout
            );
            assert_eq!(run.marker, GATHERED_AT, "{status}");
        }
    }

    /// Any other refusal, such as the review gate's 422, fails the run and keeps the marker,
    /// so the week's releases carry over.
    #[test]
    fn release_notes_blog_post_refusal_keeps_the_marker() {
        if !nu_available() {
            return;
        }
        let (api, _) = serve_api(&[
            ("GET /api/v1/content-types", 200, ARTICLE_TYPES),
            (
                "POST /api/v1/content",
                422,
                r#"{"error": "review_required", "message": "AI-drafted content needs review"}"#,
            ),
        ]);
        let run = run_release_post("storefront-blog", &api, Some(("post.json", GOOD_POST)));
        assert!(!run.ok);
        assert!(run.stderr.contains("answered 422"), "{}", run.stderr);
        assert_eq!(run.marker, OLD_MARKER);
    }

    /// A deliberate skip calls nothing and moves the marker.
    #[test]
    fn release_notes_blog_skip_posts_nothing() {
        if !nu_available() {
            return;
        }
        let (api, requests) = serve_api(&[]);
        let run = run_release_post(
            "storefront-blog",
            &api,
            Some(("post.json", r#"{"skip": true, "reason": "internal only"}"#)),
        );
        assert!(run.ok, "{}", run.stderr);
        assert!(requests.lock().unwrap().is_empty());
        assert_eq!(run.marker, GATHERED_AT);
    }

    /// The `newsletter` target, the rollback, still drafts an edition and touches no blog.
    #[test]
    fn release_notes_newsletter_target_still_drafts_an_edition() {
        if !nu_available() {
            return;
        }
        let (api, requests) = serve_api(&[("POST /api/v1/editions", 201, r#"{"id": 5}"#)]);
        let edition = r#"{"subject": "Search is faster", "preview_text": "Results as you type.", "body_md": "- **Search**: faster."}"#;
        let run = run_release_post("newsletter", &api, Some(("edition.json", edition)));
        assert!(run.ok, "{}", run.stderr);
        assert!(
            run.stdout
                .contains("draft edition 5 created on news: Search is faster"),
            "{}",
            run.stdout
        );
        assert_eq!(run.marker, GATHERED_AT);
        let requests = requests.lock().unwrap();
        let routes: Vec<&str> = requests.iter().map(|(r, _)| r.as_str()).collect();
        assert_eq!(routes, ["POST /api/v1/editions"]);
        let sent: serde_json::Value = serde_json::from_str(&requests[0].1).unwrap();
        assert_eq!(sent["list"], "news");
        assert_eq!(sent["subject"], "Search is faster");
        assert_eq!(sent["preview_text"], "Results as you type.");
    }

    /// Query partition: the reporting action and the worker action
    /// must never gather the same issue. The worker pins the single `AI Agent`
    /// value `Queued`; the reporter ships with no query at all, and its
    /// `parents` list is nominated by id, so no issue can match both. This is
    /// the mechanical guard `actions/youtrack.yml` points at.
    #[test]
    fn shipped_action_queries_are_disjoint() {
        let worker = validate_str(
            include_str!("../actions/youtrack.yml"),
            "actions/youtrack.yml",
        )
        .unwrap()
        .action;
        let reporter = validate_str(
            include_str!("../actions/closed-issue-summary.yml"),
            "actions/closed-issue-summary.yml",
        )
        .unwrap()
        .action;

        let Some(NativeConfig::Youtrack(w)) = &worker.native else {
            panic!("expected youtrack native config");
        };
        let Some(NativeConfig::ClosedIssueSummary(r)) = &reporter.native else {
            panic!("expected closed-issue-summary native config");
        };

        assert!(
            w.youtrack.query.contains("AI Agent: Queued"),
            "the worker owns the Queued value: {}",
            w.youtrack.query
        );
        assert!(
            r.query.trim().is_empty() || !r.query.contains("AI Agent: Queued"),
            "the reporting query must not select the worker's value: {}",
            r.query
        );
    }

    #[test]
    fn validate_str_rejects_unknown_kind() {
        let raw = "name: yt\nkind: bogus\nnative: {}\n";
        assert!(matches!(
            validate_str(raw, "<candidate>").unwrap_err(),
            Error::Yaml(_)
        ));
    }

    #[test]
    fn validate_str_rejects_retired_forgejo_ci_fix_kind() {
        let raw = "name: fix\nkind: forgejo-ci-fix\nnative: {}\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("forgejo-ci-fix"), "{msg}");
        assert!(matches!(err, Error::ActionRetiredKind { .. }));
    }

    #[test]
    fn validate_str_rejects_retired_ci_failure_analysis_kind() {
        let raw = "name: analysis\nkind: ci-failure-analysis\nnative: {}\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("ci-failure-analysis"), "{msg}");
        assert!(matches!(err, Error::ActionRetiredKind { .. }));
    }

    #[test]
    fn validate_str_rejects_retired_ci_failure_reconcile_kind() {
        let raw = "name: reconcile\nkind: ci-failure-reconcile\nnative: {}\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("ci-failure-reconcile"), "{msg}");
        assert!(matches!(err, Error::ActionRetiredKind { .. }));
    }

    #[test]
    fn scripted_kind_still_requires_prompt() {
        // An explicit `kind: scripted` validates its script fields as before.
        let raw = "name: demo\nkind: scripted\ninput:\n  command: echo '[]'\n";
        let err = validate_str(raw, "<candidate>").unwrap_err();
        assert!(matches!(err, Error::ActionMissingField { field, .. } if field == "prompt"));
    }
}

fn default_enabled() -> bool {
    true
}

/// SPEC-3.1.1 through SPEC-3.1.12: "`scripted` runs `input.command` (emits a JSON array) -> `filter`
/// -> `pre` -> `prompt` -> `claude` -> `post`."
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InputBlock {
    pub command: Script,
}

/// SPEC-3.1.1 through SPEC-3.1.12 / SPEC-3.2.1 through SPEC-3.2.13: "`claude` block: `cwd`, `allowed_tools`,
/// `permission_mode`, `model`, `effort`, `autocompact`. Precedence for model,
/// effort and autocompact: action value, then the `claude` settings section,
/// then the Claude CLI default."
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClaudeBlock {
    pub cwd: Option<String>,
    pub allowed_tools: Option<String>,
    pub permission_mode: Option<String>,
    /// Model this action pins, passed through to `--model`
    /// untouched (no validation here; the `claude` CLI owns that). Unset falls
    /// back to the global `config.claude.model`, then to the CLI's own default.
    pub model: Option<String>,
    /// Effort level this action pins, passed through to `--effort`
    /// untouched. Unset falls back to the global `config.claude.effort`, then to
    /// the CLI's own default. Deliberately a string, not an enum: a level
    /// Anthropic adds later must parse here without a runner release. The runner
    /// warns about a value outside the documented set but never rejects it.
    pub effort: Option<String>,
    /// Compaction window this action pins, passed through to
    /// `--autocompact` untouched (`auto`, or 100k-1M tokens). Unset falls back
    /// to the global `config.claude.autocompact`, then to
    /// [`crate::claude::DEFAULT_AUTOCOMPACT`]. A bounded window is what stops a
    /// completed operation's tool payloads being resent on every later turn.
    pub autocompact: Option<String>,
}

/// SPEC-3.1.1 through SPEC-3.1.12: "Optional `output.file` (relative to the state dir) appends one
/// JSON record per job outcome, the same shape the DB's `job_outcomes` table
/// stores; unset writes nothing."
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct OutputBlock {
    pub file: Option<String>,
}

/// SPEC-3.1.1 through SPEC-3.1.12: "Per-action `limits`: `max_attempts_per_key` (default 3),
/// `max_runs_per_day` (20), `claude_timeout_seconds` (600),
/// `daily_budget_usd` (5.00), `run_budget_usd`, `budget_warn_fraction`,
/// `max_issues_per_run`, `review_timeout_seconds` (1800), `step_timeout_seconds`
/// (600)."
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub max_attempts_per_key: Option<u32>,
    pub max_runs_per_day: Option<u32>,
    pub claude_timeout_seconds: Option<u32>,
    pub daily_budget_usd: Option<f64>,
    /// Dollars ONE run may spend. `daily_budget_usd` bounds a whole
    /// day across runs; this bounds a single firing, so one runaway run cannot
    /// eat the day. Read once before the run starts and never re-read, so it
    /// cannot be raised mid-run: raising it means editing this file and
    /// starting a new run. Unset falls back to the effective
    /// `daily_budget_usd`, which is why adding the ceiling loosens nothing.
    pub run_budget_usd: Option<f64>,
    /// Fraction of `run_budget_usd` at which the run warns once.
    /// Unset (and any value outside `(0, 1]`) is
    /// [`crate::usage::DEFAULT_WARN_FRACTION`], 80 percent.
    pub budget_warn_fraction: Option<f64>,
    /// Issues ONE run may create in the tracker. `max_runs_per_day`
    /// bounds how often an action fires; this bounds what a single firing can
    /// author, so a misfiring run opens a handful of issues rather than a
    /// hundred. Unset falls back to
    /// [`crate::provider::DEFAULT_MAX_ISSUES_PER_RUN`]; `0` creates nothing.
    pub max_issues_per_run: Option<u32>,
    /// Timeout for the post-success review session: a
    /// fresh-context claude session that checks the completed work against
    /// the issue before finalize promotes the PR to ready. `youtrack` kind
    /// only. Unset falls back to [`crate::job::RunnerDefaults::review_timeout_seconds`]
    /// (1800); `Some(0)` is rejected at load (see `validate_native`).
    pub review_timeout_seconds: Option<u32>,
    /// SPEC-3.1.6, SPEC-3.2.13: the limit each script step runs under
    /// (`input.command`, `filter`, `pre`, `prompt`, `post`), counted per step.
    /// Unset is [`crate::snippet::DEFAULT_STEP_TIMEOUT_SECS`] (600); `Some(0)`
    /// is rejected at load, since it would end every step at once.
    pub step_timeout_seconds: Option<u32>,
}

/// SPEC-3.1.1 through SPEC-3.1.12: "`concurrency` has `max_parallel` and a `key` list; two jobs
/// sharing a concurrency key never overlap, across scheduled runs and manual
/// triggers."
///
/// Per-action keyed parallel execution.
///
/// Within a run, jobs are partitioned by a *concurrency key* resolved from each
/// job's fields ([`Concurrency::key`]). At most one job per resolved key runs at
/// a time (same key serializes); distinct keys run in parallel up to
/// [`Concurrency::max_parallel`]. Per-key concurrency is fixed at 1 - two jobs
/// against the same repo would collide on the clone dir, branch, and PR - so
/// only `max_parallel` is tunable.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Concurrency {
    /// Maximum distinct-key jobs in flight at once within a run. `1` (the
    /// default) reproduces the original strictly-sequential behavior.
    pub max_parallel: u32,
    /// Job fields whose values compose the concurrency key, in order. Defaults
    /// to the project / repo / workflow tuple. Configurable, not hard-coded, so
    /// the serialization scope can be widened (e.g. a whole project) or narrowed
    /// without a code change. `workflow` is forward-looking (reserved for a
    /// future Forgejo-failed-workflow action) and unset on YouTrack jobs today.
    pub key: Vec<String>,
    /// The most runner PRs on one repo that may have CI pending at
    /// once. A youtrack pickup for a repo at the cap is deferred, and a
    /// behind-base branch update waits at the cap. `0` disables both gates.
    pub max_ci_in_flight_per_repo: u32,
}

impl Default for Concurrency {
    fn default() -> Self {
        Self {
            max_parallel: 1,
            key: default_concurrency_key(),
            max_ci_in_flight_per_repo: DEFAULT_MAX_CI_IN_FLIGHT_PER_REPO,
        }
    }
}

/// [`Concurrency::max_ci_in_flight_per_repo`]'s default.
pub const DEFAULT_MAX_CI_IN_FLIGHT_PER_REPO: u32 = 3;

fn default_concurrency_key() -> Vec<String> {
    vec![
        "project".to_string(),
        "repo".to_string(),
        "workflow".to_string(),
    ]
}

/// SPEC-3.1.1 through SPEC-3.1.12: "Schedule: `kind: interval` (`humantime` duration, e.g. `30m`),
/// `kind: cron` (5-field or 6-field expression), or `kind: manual` (only
/// `trigger` fires it)."
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub struct Schedule {
    pub kind: ScheduleKind,
    #[serde(default)]
    pub spec: Option<String>,
}

/// SPEC-3.1.1 through SPEC-3.1.12: the three `Schedule::kind` values.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKind {
    Interval,
    Cron,
    Manual,
}

/// SPEC-3.1.1 through SPEC-3.1.12: "The directory is rescanned every scheduler tick, so new files
/// need no restart", which requires detecting an on-disk edit to a
/// previously loaded action.
///
/// Action + provenance: original file path and SHA-256 of the on-disk YAML.
/// The DB indexes the hash so the daemon can detect on-disk edits.
#[derive(Debug, Clone)]
pub struct LoadedAction {
    pub action: Action,
    pub path: PathBuf,
    pub yaml_sha256: String,
}

/// SPEC-3.1.1 through SPEC-3.1.12: "An action is a YAML file `*.yml` in `<config dir>/actions/`."
///
/// Load a YAML file as an [`Action`]. Path resolution rules:
///
/// - If `arg` exists as a file, use it.
/// - Else, look for `<actions_dir>/<arg>.yml` and `.yaml`.
pub fn resolve_action_path(arg: &str, actions_dir: &Path) -> Option<PathBuf> {
    let direct = PathBuf::from(arg);
    if direct.is_file() {
        return Some(direct);
    }
    for ext in ["yml", "yaml"] {
        let p = actions_dir.join(format!("{}.{}", arg, ext));
        if p.is_file() {
            return Some(p);
        }
    }
    None
}

/// SPEC-3.1.1 through SPEC-3.1.12: "A file that fails to parse is recorded with a parse error and
/// never scheduled."
pub fn load_from_path(path: &Path) -> Result<LoadedAction> {
    let raw = std::fs::read_to_string(path)?;
    let mut loaded = validate_str(&raw, &path.display().to_string())?;
    loaded.path = path.to_path_buf();
    Ok(loaded)
}

/// Validate raw YAML as an [`Action`] without touching disk, computing the
/// same sha256 provenance [`load_from_path`] does. `label` names the candidate
/// source in error messages (e.g. the would-be file path); the returned
/// `path` is set to it but callers that persist should overwrite it with the
/// real destination. Used by the web UI to reject broken YAML before it ever
/// reaches `actions/<name>.yml`.
/// SPEC-3.1.1 through SPEC-3.1.12: "A retired kind ... fails to load with an error naming the
/// retired kind, checked before the general YAML parse."
///
/// Kinds retired: `forgejo-ci-fix`, `ci-failure-analysis`
/// and `ci-failure-reconcile` no longer deserialize into [`ActionKind`] at all, so
/// a plain serde error would read as an unknown-variant typo rather than telling
/// an operator their deployment still carries a retired action file. Checked
/// before the real parse, against the raw `kind:` value, so the retired-kind
/// error fires instead of the generic YAML error.
const RETIRED_KINDS: &[&str] = &[
    "forgejo-ci-fix",
    "ci-failure-analysis",
    "ci-failure-reconcile",
];

/// SPEC-3.1.1 through SPEC-3.1.12: retired-kind rejection, see [`RETIRED_KINDS`].
fn reject_retired_kind(raw: &str, label: &str) -> Result<()> {
    let Ok(value) = serde_yaml::from_str::<serde_yaml::Value>(raw) else {
        return Ok(());
    };
    let Some(kind) = value.get("kind").and_then(|k| k.as_str()) else {
        return Ok(());
    };
    if RETIRED_KINDS.contains(&kind) {
        return Err(Error::ActionRetiredKind {
            kind: kind.to_string(),
            path: label.to_string(),
        });
    }
    Ok(())
}

/// SPEC-3.1.1 through SPEC-3.1.12: "An unknown `native.youtrack.prompt_preset` value fails to load
/// with an error naming it and the valid presets, checked before the general
/// YAML parse."
///
/// Checked on raw YAML before the parse: the untagged `native:` enum would
/// otherwise report a bad preset as "did not match any variant", naming no field.
fn reject_unknown_prompt_preset(raw: &str, label: &str) -> Result<()> {
    let Ok(value) = serde_yaml::from_str::<serde_yaml::Value>(raw) else {
        // Not YAML at all: the real parse right after this reports why.
        return Ok(());
    };
    let Some(v) = value
        .get("native")
        .and_then(|n| n.get("youtrack"))
        .and_then(|y| y.get("prompt_preset"))
    else {
        return Ok(());
    };
    if PromptPreset::ALL
        .iter()
        .any(|p| v.as_str() == Some(p.as_str()))
    {
        return Ok(());
    }
    let shown = match v.as_str() {
        Some(s) => s.to_string(),
        None => format!("{v:?}"),
    };
    let expected: Vec<&str> = PromptPreset::ALL.iter().map(|p| p.as_str()).collect();
    Err(Error::ActionInvalidField {
        name: value
            .get("name")
            .and_then(|n| n.as_str())
            .unwrap_or("(unnamed)")
            .to_string(),
        field: "native.youtrack.prompt_preset".to_string(),
        reason: format!(
            "unknown preset `{shown}`; expected one of: {}",
            expected.join(", ")
        ),
        path: label.to_string(),
    })
}

/// SPEC-3.1.1 through SPEC-3.1.12: "Parsing rejects unknown fields (`deny_unknown_fields`)";
/// drives the retired-kind, prompt-preset and required-field checks above
/// `serde`'s own validation.
pub fn validate_str(raw: &str, label: &str) -> Result<LoadedAction> {
    reject_retired_kind(raw, label)?;
    reject_unknown_prompt_preset(raw, label)?;
    let action: Action = serde_yaml::from_str(raw)?;

    // Required-field validation that goes beyond what serde catches with
    // `#[serde(deny_unknown_fields)]` (which already catches typos).
    if action.name.trim().is_empty() {
        return Err(Error::ActionMissingField {
            name: "(unnamed)".into(),
            field: "name".into(),
            path: label.to_string(),
        });
    }

    // `kind` selects which fields are required. Scripted actions
    // validate their script-bearing fields exactly as before; native kinds
    // ignore those and require a matching typed `NativeConfig` instead.
    if action.kind.is_native() {
        validate_native(&action, label)?;
    } else {
        validate_scripted(&action, label)?;
    }
    validate_action_env(&action, label)?;
    // SPEC-3.2.13: `0` would end every script step the moment it started.
    if action.limits.step_timeout_seconds == Some(0) {
        return Err(Error::ActionInvalidField {
            name: action.name.clone(),
            field: "limits.step_timeout_seconds".to_string(),
            reason: "must be at least 1 second".to_string(),
            path: label.to_string(),
        });
    }

    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    let yaml_sha256 = hex::encode(hasher.finalize());

    Ok(LoadedAction {
        action,
        path: PathBuf::from(label),
        yaml_sha256,
    })
}

/// SPEC-3.1.1 through SPEC-3.1.12: "Optional `env` and `secrets` blocks (`scripted` only ...): each
/// key is a shell-safe variable name (`A-Z0-9_`), named in at most one of the
/// two blocks, and a `secrets` value names a non-empty secret."
///
/// The `env` and `secrets` blocks: scripted only, with shell-safe
/// variable names, each named once.
fn validate_action_env(action: &Action, label: &str) -> Result<()> {
    let invalid = |field: &str, reason: String| Error::ActionInvalidField {
        name: action.name.clone(),
        field: field.to_string(),
        reason,
        path: label.to_string(),
    };
    for (field, block) in [("env", &action.env), ("secrets", &action.secrets)] {
        if block.is_empty() {
            continue;
        }
        if action.kind.is_native() {
            return Err(invalid(
                field,
                "only `kind: scripted` takes this block; native kinds use `token_ref`".into(),
            ));
        }
        for var in block.keys() {
            let mut chars = var.chars();
            let good = chars
                .next()
                .is_some_and(|c| c.is_ascii_uppercase() || c == '_')
                && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
            if !good {
                return Err(invalid(
                    field,
                    format!("`{var}` is not a variable name: use A-Z, 0-9 and _"),
                ));
            }
        }
    }
    if let Some(var) = action.env.keys().find(|v| action.secrets.contains_key(*v)) {
        return Err(invalid(
            "secrets",
            format!("`{var}` is in both `env` and `secrets`"),
        ));
    }
    if let Some((var, _)) = action.secrets.iter().find(|(_, s)| s.trim().is_empty()) {
        return Err(invalid("secrets", format!("`{var}` names no secret")));
    }
    Ok(())
}

/// SPEC-3.1.1 through SPEC-3.1.12: a `scripted` action's `input.command` -> ... -> `prompt` -> ...
/// pipeline requires both to be present and non-empty.
///
/// Validate the script-bearing fields a `scripted` action requires:
/// a non-empty `input.command` and a non-empty `prompt`.
fn validate_scripted(action: &Action, label: &str) -> Result<()> {
    let missing = |field: &str| Error::ActionMissingField {
        name: action.name.clone(),
        field: field.to_string(),
        path: label.to_string(),
    };
    let input = action
        .input
        .as_ref()
        .ok_or_else(|| missing("input.command"))?;
    if input.command.code().trim().is_empty() {
        return Err(missing("input.command"));
    }
    let prompt = action.prompt.as_ref().ok_or_else(|| missing("prompt"))?;
    if prompt.code().trim().is_empty() {
        return Err(missing("prompt"));
    }
    Ok(())
}

/// SPEC-3.1.1 through SPEC-3.1.12: "A native kind requires a matching `native` block." SPEC-3.3.1 through SPEC-3.3.25:
/// rejects a non-humantime `dependencies.recheck_timeout` at load rather than
/// falling back silently at gate time. SPEC-3.1.1 through SPEC-3.1.12's `limits.review_timeout_seconds`
/// bullet: `Some(0)` is rejected (a zero-second review session
/// always reads as a crash). SPEC-3.3.8 through SPEC-3.3.19: warns once on the deprecated
/// `automerge.wait_seconds` / `check_interval_seconds` and `states.state_done`
/// keys rather than failing to load.
///
/// Validate a native action: it must carry a `native` config whose variant
/// matches `kind`. The script-bearing fields are not required.
fn validate_native(action: &Action, label: &str) -> Result<()> {
    let native = action
        .native
        .as_ref()
        .ok_or_else(|| Error::ActionMissingField {
            name: action.name.clone(),
            field: "native".to_string(),
            path: label.to_string(),
        })?;
    if native.kind() != action.kind {
        return Err(Error::ActionKindMismatch {
            name: action.name.clone(),
            kind: action.kind.as_str().to_string(),
            native: native.kind().as_str().to_string(),
            path: label.to_string(),
        });
    }
    // Reject a `dependencies.recheck_timeout` that is not a valid
    // humantime duration at load, so a bad value fails fast instead of at gate
    // time (where it would silently fall back to the default).
    if let NativeConfig::Youtrack(cfg) = native {
        let raw = &cfg.youtrack.dependencies.recheck_timeout;
        if let Err(e) = humantime::parse_duration(raw) {
            return Err(Error::ActionInvalidField {
                name: action.name.clone(),
                field: "native.youtrack.dependencies.recheck_timeout".to_string(),
                reason: format!("`{raw}` is not a valid duration: {e}"),
                path: label.to_string(),
            });
        }
        // `limits.review_timeout_seconds`: `0` would hand the
        // review session no time to do anything, which always reads as a
        // crash/no-marker NoVerdict, so it fails fast at load instead.
        if action.limits.review_timeout_seconds == Some(0) {
            return Err(Error::ActionInvalidField {
                name: action.name.clone(),
                field: "limits.review_timeout_seconds".to_string(),
                reason: "must be at least 1 second".to_string(),
                path: label.to_string(),
            });
        }
        // `wait_seconds` / `check_interval_seconds` no longer do
        // anything (finalize no longer polls), but an action file that still
        // sets them away from their default must keep loading rather than
        // failing `deny_unknown_fields`-style. One warning per load names them
        // as deprecated so an operator notices without breaking the action.
        let default = Automerge::default();
        if cfg.youtrack.automerge.wait_seconds != default.wait_seconds
            || cfg.youtrack.automerge.check_interval_seconds != default.check_interval_seconds
        {
            warn!(
                action = %action.name,
                path = %label,
                "automerge.wait_seconds / automerge.check_interval_seconds are deprecated and ignored: automerge is now triggered by the run-succeeded webhook instead of a polling wait. Remove both keys from the action file, or save the action's structured form, which resets them."
            );
        }
        // `states.state_done` no longer does anything (a YouTrack
        // workflow closes the issue when its own PR merges, not the runner),
        // but an action file that still sets it away from the default must
        // keep loading rather than failing `deny_unknown_fields`-style.
        let default_states = YoutrackStates::default();
        if cfg.youtrack.states.state_done != default_states.state_done {
            warn!(
                action = %action.name,
                path = %label,
                "states.state_done is deprecated and ignored: a YouTrack workflow now resolves an issue when its own PR merges, not the runner. Remove the key from the action file, or save the action's structured form, which resets it."
            );
        }
        // SPEC-3.3.34: a check/install-hooks variable that is set but empty
        // or unparsable stops the daemon at start, naming the variable and
        // the action; an unset variable is fine here (deferred to run time as
        // disabled, or an incomplete configuration for a named `*_env` key).
        for (field, resolved) in [
            (
                "native.youtrack.check_command_env",
                cfg.youtrack
                    .resolve_check_command(|k| std::env::var(k).ok()),
            ),
            (
                "native.youtrack.install_hooks_command_env",
                cfg.youtrack
                    .resolve_install_hooks_command(|k| std::env::var(k).ok()),
            ),
        ] {
            if let ResolvedCommand::Invalid { var, reason } = resolved {
                return Err(Error::ActionInvalidField {
                    name: action.name.clone(),
                    field: field.to_string(),
                    reason: format!("environment variable `{var}` {reason}"),
                    path: label.to_string(),
                });
            }
        }
    }
    Ok(())
}

/// SPEC-3.1.1 through SPEC-3.1.12: "An action is a YAML file `*.yml` in `<config dir>/actions/`."
///
/// Resolve `arg` to a path and load. Convenience for the CLI.
pub fn load(arg: &str, actions_dir: &Path) -> Result<LoadedAction> {
    let path = resolve_action_path(arg, actions_dir).ok_or_else(|| Error::ActionNotFound {
        name: arg.to_string(),
        searched: actions_dir.display().to_string(),
    })?;
    load_from_path(&path)
}
