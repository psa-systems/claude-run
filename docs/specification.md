# claude-run Specification

This document is normative. It describes claude-run as implemented in the source tree (Rust crate, SQL migrations,
templates, container build files), and code that disagrees with it is a defect. A requirement carries an identifier of the form
`SPEC-<chapter>.<section>.<n>`, for example `SPEC-3.3.1`: `<chapter>.<section>` is the number of the `###` heading it
sits under and `<n>` counts the requirements in that section from 1. Code cites a requirement by this identifier.

## 1. Purpose and scope

### 1.1 Purpose

- **SPEC-1.1.1**: claude-run is a single-binary daemon plus CLI that drives the Claude Code CLI (`claude`) from work sources. It feeds
  three kinds of input to Claude sessions and acts on the results:

  - Issue-tracker issues: a YouTrack issue marked queued is cloned, worked on by Claude, and turned into a pull request.
  - CI failures: signed webhook deliveries from a Forgejo or GitHub instance are triaged, and a tracker issue is created
    or updated for them.
  - Pull-request comments: a comment starting with a configurable trigger (default `/claude`) runs Claude against the
    pull-request branch or turns a plain-issue comment into a queued tracker issue.

- **SPEC-1.1.2**: Users are operators of a runner instance. The web UI, the HTTP API and the CLI control a single daemon with a single
  state store. Several instances may be peered to share liveness, webhook claims, work ownership, lifecycle notices and run summaries (`SPEC-3.17.1` through `SPEC-3.17.22`); each
  still keeps its own state store.

### 1.2 Exclusions

- **SPEC-1.2.1**: It does not: host a git forge or tracker, terminate TLS (a reverse proxy is expected), provide per-user permissions
  beyond "authenticated account", write to the tracker state outside the configured fields, or poll for CI failures
  (failures arrive only by webhook).

## 2. Architecture

### 2.1 Build and runtime

- **SPEC-2.1.1**: One Cargo package `claude-run` with a library (`src/lib.rs`) and one binary (`src/bin/claude-run.rs`). No workspace.

- **SPEC-2.1.2**: Rust 2021, Tokio multi-thread runtime, axum 0.8 for HTTP, sqlx 0.9 (`any` driver, SQLite and PostgreSQL), askama
  templates for the web UI, clap 4 for the CLI, `tracing` with JSON output for logs, `age` for secret encryption,
  `argon2` and `totp-rs` for web accounts, `lettre` for SMTP, `rmcp` for MCP, `reqwest` (rustls) for outbound HTTP.

- **SPEC-2.1.3**: `build.rs` embeds the 12-character git SHA and the UTC build date (from `CLAUDE_RUN_GIT_SHA` / `CLAUDE_RUN_BUILD_DATE`
  or a local probe, else `unknown`); both appear in `claude_run::VERSION`.

- **SPEC-2.1.4**: Migrations, templates, `assets/htmx.min.js`, `assets/idiomorph-ext.min.js` and `deploy/bot-CLAUDE.md` are embedded at
  compile time.

### 2.2 Process model

- **SPEC-2.2.1**: `claude-run serve` starts one daemon. It holds a single-instance pidfile lock (`flock`, non-blocking) in the runtime
  directory and runs these concurrent tasks:

  - Scheduler: a 5-second tick. For each enabled, unpaused, non-`manual` action it fires a pickup run when the
    re-gather interval (setting `concurrency.regather_interval_secs`, default 60) has elapsed, no gather for that action
    is in flight, and the action's `concurrency.max_parallel` cap has a free slot. The scheduler does nothing while the
    daemon is globally paused or while the Claude credential is not ready. An action's own schedule (3.1) decides
    whether it is due at all: `interval` fires once that duration has elapsed since its last run's `started_at` (or
    immediately if it has never run), `cron` fires at the next matching instant (UTC) after that same timestamp (or,
    if it has never run, after the scheduler first saw it), and `manual` never auto-fires. A re-gather that finds no
    work creates no run, so a due action keeps re-gathering at the cadence until one starts. The re-gather cadence itself is tracked by the scheduler's own last-fire time in
    memory, per action, not by run rows, since a re-gather that finds only already-in-flight work creates no run row.
    The "no gather in flight" check is advisory and scheduler-only: a manual trigger always gathers regardless, and a
    scheduled pickup that narrowly loses the race still gathers rather than erroring.
  - Trigger consumer: runs actions requested by `trigger`.
  - HTTP servers: an optional unix-socket API server (disabled by `--no-socket`), a TCP server (web UI, `/api`,
    webhook routes), and an optional MCP listener.
  - Webhook consumers: CI-failure events, pull-request events, action-success events (automerge) and comment commands.
  - Background loops: automerge reconciler (300-second tick), garbage-collection sweeps (hourly tick), history-table
    retention sweep, Claude login status probe (every 600 seconds when ready, every 60 seconds when login is required).
  - On start the daemon reaps run rows left open by a dead process (closed with the `UNEXPECTED` exit code), reconciles
    tracker issues stranded in the working state, scans the actions directory, and records the serve start time. A scan
    also prunes the action index of rows whose backing YAML file no longer exists (run history is kept), and flags two
    enabled actions doing redundant work (a case-insensitive name collision, or the same native kind and effective
    source) with a WARN log and a persisted `run_events` notice on each; detection is observability-only and never
    disables either action.
  - On SIGTERM the daemon shuts down gracefully with a 30-second grace window, driven by tripping every in-flight run's
    cancellation token (3.7) at once and waiting for the run registry to drain. Runs found open at shutdown are closed
    with exit code 130 (cancelled).
  - `serve --detach` forks into the background before any tokio runtime is built (forking after would hand the child a
    corrupted scheduler), and keeps the daemonize dependency from managing the pidfile itself so it never races the
    daemon's own `flock` (sole authority: the pidfile lock taken above). It also writes a marker file next to the
    pidfile for the run's lifetime (removed on clean shutdown and recreated at the next `serve` start). A CLI command
    with no reachable daemon socket classifies daemon presence from the pidfile's liveness and this marker: a live
    pidfile with the marker present reads as running with the socket disabled, a live pidfile with no marker reads as
    undetermined (starting up, or its socket listener crashed) rather than guessing not-running, and no live pidfile
    reads as not running.

- **SPEC-2.2.2**: The TCP bind retries every 5 seconds while the address is not yet assigned. Any other bind failure disables the TCP
  surface for that run and is logged.

### 2.3 Data flow

```
tracker issue (queued) -> youtrack action -> clone -> claude session -> draft PR -> verification gate -> review session -> ready PR
forge CI failure -> webhook -> verify/replay/rate-limit -> log fetch + redact -> triage -> tracker issue
PR comment "/claude ..." -> webhook -> authorize -> claude session -> push within caps -> reply
```

- **SPEC-2.3.1**: Every external effect goes through external CLIs resolved from `PATH`: `yt` (YouTrack), `fj` (Forgejo), `gh` and a
  GitHub MCP endpoint (GitHub), `git`, `claude`, `nu` (default interpreter for scripted actions), `timeout` and `docker`.

- **SPEC-2.3.2**: Every message the runner posts to a tracker issue or a forge thread that names a forge uses that forge's own name,
  "Forgejo" or "GitHub" (`SPEC-2.3.1` through `SPEC-2.3.2`), never a fixed one: a job's messages follow the host routing of SPEC-3.3.8 through SPEC-3.3.19, and a
  comment-webhook source's messages follow its configured `provider`. The not-mergeable comment also uses the forge's own
  word for an unfinished PR ("WIP PR" on Forgejo, "draft PR" on GitHub).

### 2.4 Source layout

- **SPEC-2.4.1**: The source tree is laid out as follows:

  | Path                                                                | Role                                                                      |
  | ------------------------------------------------------------------- | ------------------------------------------------------------------------- |
  | `src/bin/claude-run.rs`                                             | CLI definition and subcommand handlers                                    |
  | `src/daemon.rs`                                                     | serve loop, scheduler, listeners, background loops                        |
  | `src/action.rs`                                                     | action YAML schema and validation                                         |
  | `src/native/`                                                       | native action handlers (`youtrack`, `closed-issue-summary`, audit prompt) |
  | `src/job.rs`, `src/claude.rs`                                       | per-job pipeline, `claude` invocation, usage and budget accounting        |
  | `src/provider/`                                                     | tracker and forge backends (`yt`, `fj`, `gh` command wrappers)            |
  | `src/web/`                                                          | web UI handlers and the two webhook listeners                             |
  | `src/auth.rs`, `src/web_admin.rs`                                   | TCP-surface authentication, accounts, TOTP, invites                       |
  | `src/api.rs`                                                        | JSON API                                                                  |
  | `src/mcp.rs`, `src/mcp_http.rs`                                     | read-only troubleshooting MCP server (stdio and HTTP)                     |
  | `src/triage.rs`, `src/autofix.rs`, `src/mint.rs`, `src/ci_failure/` | CI-failure triage, issue mint, failure store                              |
  | `src/secrets.rs`, `src/service_auth.rs`                             | encrypted secrets store, service credential materialization               |
  | `src/settings.rs`, `src/config.rs`                                  | `config.toml` and DB-backed settings                                      |
  | `src/state.rs`, `src/db.rs`                                         | state store queries, pool and migrations                                  |
  | `src/gc.rs`, `src/retention.rs`                                     | file and row retention                                                    |
  | `migrations/sqlite`, `migrations/postgres`                          | schema                                                                    |
  | `templates/`, `assets/`                                             | web UI                                                                    |
  | `oci-build/`, `compose.yml`, `deploy/`                              | container image and deployment                                            |
  | `actions/`                                                          | shipped example action files                                              |

## 3. Functional requirements

### 3.1 Actions

- **SPEC-3.1.1**: An action is a YAML file `*.yml` in `<config dir>/actions/` (override: `--actions-dir` / `CLAUDE_RUN_ACTIONS_DIR`).
  Parsing rejects unknown fields (`deny_unknown_fields`). A file that fails to parse is recorded with a parse error and
  never scheduled. The directory is rescanned every scheduler tick, so new files need no restart.

- **SPEC-3.1.2**: Action kinds: `scripted` (default), `youtrack`, `closed-issue-summary`. A native kind requires a matching `native`
  block. A retired kind (`forgejo-ci-fix`, `ci-failure-analysis`, `ci-failure-reconcile`) fails to load with an
  error naming the retired kind, checked before the general YAML parse so it reads as "retired", not as an unknown
  value.

- **SPEC-3.1.3**: An unknown `native.youtrack.prompt_preset` value fails to load with an error naming it and the valid presets,
  checked before the general YAML parse so it reads as an invalid preset, not an untagged-enum mismatch naming no
  field.

- **SPEC-3.1.4**: `scripted` runs `input.command` (emits a JSON array) -> `filter` -> `pre` -> `prompt` -> `claude` -> `post`; each
  script is a plain string or `{run, shell}`, with `nu` as the default interpreter. A successful `input.command`'s
  non-empty stderr is logged at `info`.

- **SPEC-3.1.5**: Schedule: `kind: interval` (`humantime` duration, e.g. `30m`), `kind: cron` (5-field or 6-field expression), or
  `kind: manual` (only `trigger` fires it).

- **SPEC-3.1.6**: Per-action `limits`: `max_attempts_per_key` (default 3), `max_runs_per_day` (20),
  `claude_timeout_seconds` (600), `daily_budget_usd` (5.00), `run_budget_usd`, `budget_warn_fraction`,
  `max_issues_per_run`, `review_timeout_seconds` (1800), `step_timeout_seconds` (600, `SPEC-3.2.13`). `concurrency` has
  `max_parallel` and a `key` list; two jobs sharing a concurrency key never overlap, across scheduled runs and manual
  triggers. `concurrency.max_ci_in_flight_per_repo` (default 3, `0` disables) caps the runner PRs on one repo with CI
  pending (`SPEC-3.3.1` through `SPEC-3.3.26`). The key is the literal joined value of those fields, not prefixed by the
  action name, and is held in one process-wide gate: two jobs from _different_ actions that resolve to the same key
  value also never overlap, not only two jobs of the same action.

- **SPEC-3.1.7**: `claude` block: `cwd`, `allowed_tools`, `permission_mode`, `model`, `effort`, `autocompact`. Precedence for model,
  effort and autocompact: action value, then the `claude` settings section, then the Claude CLI default (autocompact
  falls back to a built-in default window instead).

- **SPEC-3.1.8**: The daemon refuses a daily run beyond `max_runs_per_day` (exit code 4) and a run over budget (exit code 6).

- **SPEC-3.1.9**: A per-key attempt counter parks a job once it reaches the cap; `action reset-attempts` clears it.

- **SPEC-3.1.10**: Optional `link_template` renders a job key as a clickable link in the web UI, substituting `{key}`; other `{...}`
  tokens pass through unchanged.

- **SPEC-3.1.11**: Optional `output.file` (relative to the state dir) appends one JSON record per job outcome, the same shape the DB's
  `job_outcomes` table stores; unset writes nothing. Bounded by size, see 3.8.

- **SPEC-3.1.12**: Optional `env` and `secrets` blocks (`scripted` only; a native kind uses `token_ref` instead): each key is a
  shell-safe variable name (`A-Z0-9_`), named in at most one of the two blocks, and a `secrets` value names a
  non-empty secret.

### 3.2 Claude invocation

- **SPEC-3.2.1**: Each job runs `timeout <seconds>s claude --print --verbose --output-format=stream-json --permission-mode=... --allowed-tools=... [--model] [--effort] --autocompact=... [--max-budget-usd] --disallowedTools=Monitor,ScheduleWakeup
  <prompt>` with stdin closed, in its own process group (cancellation signals the group). Environment for the child sets
  `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1` and sets `BASH_DEFAULT_TIMEOUT_MS` / `BASH_MAX_TIMEOUT_MS` to the invocation's
  timeout. For a repo workdir it also sets `CARGO_TARGET_DIR` to that repo's shared target directory (`SPEC-3.10.1` through `SPEC-3.10.11`).
  `CLAUDE_RUN_DATABASE_URL`, `CLAUDE_RUN_DATABASE_URL_FILE`, `CLAUDE_RUN_SMTP_PASSWORD` and
  `CLAUDE_RUN_SMTP_PASSWORD_FILE` are removed from the child environment. Stdout events are timestamped into a per-attempt
  stream log under `<state dir>/logs/<action>/streams/`. Exit code 124 from `timeout` is recorded as a timed-out outcome.
  Each run appends one JSON record (tokens, estimated cost, duration, tool counts) to `<state dir>/logs/usage.jsonl`, and
  each invocation is recorded in `claude_invocations`.

#### Model, effort and autocompact resolution

- **SPEC-3.2.2**: `--model` and `--effort` resolve action value, then the live `claude` settings section, then omission (the `claude`
  CLI's own default applies); `--autocompact` resolves the same way but falls back to a fixed window (200000 tokens)
  rather than omission, because the CLI's own `auto` scales to the model's whole context window, and on a large-context
  model a long tool-heavy session would then never compact, resending every completed tool payload on every turn so
  spend grows with the square of the tool-call count rather than linearly in it. A resolved effort level outside the
  CLI's documented set (`low`, `medium`, `high`, `xhigh`, `max`) is passed through unchanged after one warning naming the
  value and its source: the CLI itself only ignores an unknown level and falls back to its own default, so without the
  warning a typo would silently downgrade effort for every run.

#### Per-invocation spend ceiling

- **SPEC-3.2.3**: The run's remaining budget (`limits.run_budget_usd`, see 3.1, minus what the run has already spent) is passed as
  `--max-budget-usd` on every invocation, so a single runaway session cannot overshoot the run's ceiling between the
  runner's own between-job checks; an unset remaining budget passes no flag. Each invocation's reported cost is folded
  into the run's shared ledger before any other branch can discard the result, including a cancelled invocation, so a
  cancelled run still bills what it actually spent. The ledger's ceiling is resolved once, before the run starts, and
  is immutable for the run's lifetime: no job can raise it mid-run.

#### Cancellation and the process group

- **SPEC-3.2.4**: `claude` and the `timeout` wrapper around it run in a process group whose id equals the wrapped child's pid
  (`setpgid(0)`), so a cancellation or a timeout signals the whole tree (the wrapper, `claude`, and anything it spawned)
  at once rather than leaving a descendant orphaned. Termination is SIGTERM, then (if the group has not exited within a
  short grace window) SIGKILL. The wait for the child is a poll loop rather than a blocking `wait`, so an operator
  cancel is observed promptly without a dedicated thread per invocation.

#### Result-exit grace and the background-task backstop

- **SPEC-3.2.5**: Once `claude`'s terminal `result` event appears in the stream log the turn is functionally done; the child gets a
  grace window (30 seconds) to exit on its own, after which the runner force-terminates the group and finalizes from
  the already-captured result rather than waiting out the job's full timeout. This is the backstop behind the
  disallowed-tools restriction below: a session is not expected to still be working once it has reported its result, so
  a result followed by a hang is treated as a leftover background task, not as more legitimate work in progress.

- **SPEC-3.2.6**: A `claude` child always runs with `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1` and `--disallowedTools=Monitor,ScheduleWakeup`,
  because a session run under `--print` is over the instant its turn ends: a turn that ends waiting on a background
  `Bash` task, a `Monitor`, or a `ScheduleWakeup` never resumes. As a further backstop, the stream log is scanned for a
  `system`/`task_updated` event with `patch.status: killed` that appears AFTER the terminal `result` event; a match
  means a background task outlived the session's own report of success, and the runner overrides that into a
  non-transient failure naming the task id rather than reporting it as a clean success.

#### Failure classification

- **SPEC-3.2.7**: An invocation's outcome is one of: a normal result (`ok` from the terminal event's `is_error`), a non-transient
  failure (a nonzero exit with no authentication signal, or a terminal event present but marked an error), a transient
  failure (the terminal event's `api_error_status` or `error` names a rate limit; never a timeout), a timed-out run
  (`timeout`'s exit code 124), a killed run (exit code 137, SIGKILL, with no terminal result captured; typically an
  out-of-memory kill), or a login-required run.

- **SPEC-3.2.8**: A run is login-required when the CLI reports a structured `authentication_failed`: either on a single event anywhere
  in the stream (checked against the nonzero-exit path), or via three or more `system`/`api_retry` events carrying that
  same structured error observed during the wait loop, which force-terminates the child well below the job's timeout
  rather than waiting it out. Detection keys only on the structured `error` field, never on human-readable text the CLI
  may reword between releases. A login-required outcome is always transient (no attempt spent) and trips the daemon's
  readiness gate (3.7) so no further Claude work starts until a fresh sign-in.

#### Stream-log relay and read failures

- **SPEC-3.2.9**: The stream log is the only record of an invocation's events, written by a relay thread that copies the child's piped
  stdout line by line, stamping each parseable JSON event with an arrival-time `ts`; a line that fails to parse passes
  through unstamped rather than being dropped. A relay I/O failure (for example a full log partition) is carried out as
  an explicit error rather than discarded: if the terminal result was already captured before the relay died, the run
  still finalizes from it, with the truncation logged; if not, the run is reported as a transient failure naming the
  write error and the log path, so it spends no attempt rather than being blamed for an agent silence the runner itself
  produced. Reading the stream log back (to find the terminal result or the last assistant text) carries its own
  read failure out the same way: an unreadable log finalizes as a transient failure, while a log that reads fine but
  simply has no terminal `result` event is a real, non-transient claude-side outcome.

#### Usage, cost and rate-limit accounting

- **SPEC-3.2.10**: Each invocation's stream log is replayed once to attribute tokens, tool-call counts and context growth per tool (a
  turn is attributed to the tool whose result most recently entered its context), and to capture the last-seen Claude
  plan rate-limit reading (`five_hour` / `seven_day` utilization) plus a count of `api_retry` events per reason; every
  rate-limit field stays absent rather than defaulting to zero when the CLI reported none. One `claude usage` log line
  is emitted per invocation, at `warn` instead of `info` when the plan status is not `allowed` or either window's
  utilization is at least 90%, so an operator sees a tightening limit before the next invocation is throttled outright.
  Each invocation is also persisted to `claude_invocations` (3.2's closing sentence) immediately after it returns,
  independent of the outcome, since the invocation already succeeded or failed on its own terms; a persistence failure
  is logged and never fails the job. Context growth that stays flat as the number of tool calls grows is linear
  accounting (SPEC-3.2.2's fixed autocompact window doing its job); growth that rises with the tool-call count is quadratic.

#### Job pipeline orchestration

- **SPEC-3.2.11**: A scripted job's per-job pipeline is: `filter` -> workdir creation -> `pre` steps -> `prompt` -> `claude` -> `post`
  steps -> outcome record -> guarded workdir cleanup (SPEC-3.2.12). `post` runs on every path that reached the workdir,
  including a `filter`/`pre`/`prompt` failure or an operator cancel, with a synthesized `$claude_result` describing
  why `claude` did not run, so a `post` script always sees a uniform shape. A job's attempt is not counted, and its
  daily run/cost ledger does not advance, on three paths: a transient `claude` result (SPEC-3.2.7 through SPEC-3.2.8), an operator cancel taken
  before or during the invocation, and a global pause (or a login-required stop) taken after the job started but
  before `claude` ran; a `post` script can additionally suppress attempt counting itself by writing
  `$workdir/.claude-run-skip-attempt` (a parked or blocked job). A job's key is its `dedup_key` field value, or a
  positional fallback when unset or absent; two jobs sharing a concurrency key (3.1) never overlap, computed by joining
  the configured key fields with a unit separator, falling back to the job's own key when none of those fields are
  present on it.

#### Workdir resolution and the local-only-work guard

- **SPEC-3.2.12**: A job's workdir base resolves in order: the action's own `workdir_base` field, then `CLAUDE_RUN_WORKDIR_BASE`, then
  `<data dir>/workdirs`; the job's workdir is `<base>/<action name>/<job key>`. Every runner deletes a job's workdir
  through one guarded path that first checks whether it holds local-only work: a local branch tip the remote does not
  have under that same branch name (excluding a tip that merely equals the remote default branch's tip, which has no
  commits of its own), a tracked or staged modification, an untracked and non-ignored file, or a stash. Any local-only
  work, or a git or network failure while checking, preserves the workdir (after pruning gitignored build artifacts)
  rather than risking a wrong delete; only a clean check with nothing local-only found deletes it. A caller with a forge
  token in scope authenticates the one network call this check makes (`ls-remote origin`) per invocation via the
  token's own userinfo, since the clone's `origin` remote carries no embedded credential.

#### Snippet execution

- **SPEC-3.2.13**: Each `filter` / `pre` / `prompt` / `post` step, and a native kind's own snippets, run as a separate
  interpreter process rather than in-process. For the `nu` interpreter (the default), bindings (`$job`, `$workdir`,
  `$claude_result`, ...) are each written to a sibling JSON tempfile and loaded by a generated `let`-binding prelude,
  avoiding any quoting issue from embedding a value directly in the script source; for any other declared interpreter,
  each binding is instead exposed as an environment variable holding its compact-JSON value. An action's `env` and
  `secrets` blocks (3.1) are set on the snippet's own process only, never on the `claude` child, and every secret value
  is replaced with a fixed placeholder in both the snippet's stdout and stderr before either is logged, returned, or
  folded into a later prompt, so a script that prints a secret cannot leak it. Each such process, `input.command`
  included, runs in its own process group under the action's `limits.step_timeout_seconds` (default 600), counted per
  step. A step that reaches its limit, or that a cancel reaches while it runs (`SPEC-3.7.2`), has its whole process
  group sent SIGTERM and, after the grace period of `SPEC-3.7.2`, SIGKILL, and fails with an error naming the step, the
  limit or the cancel, and the last 20 lines of its secret-scrubbed output. The `post` step that a cancel causes to run
  is not ended by that cancel; it is bounded only by its own limit. A step that ends within its limit behaves as before.

### 3.3 YouTrack action (`kind: youtrack`)

- **SPEC-3.3.1**: Gather: query the tracker with `native.youtrack.query` (default `-Resolved AI Agent: Queued`, with the placeholder
  `{{audit_project}}` replaced by `audit_project`, default `AUDIT`), resolve each issue's repository from its project's
  enabled VCS integration, drop issues with no integration, and drop issues whose repository the forge token cannot
  read (they stay queued).

- **SPEC-3.3.2**: Eligibility, checked at gather time and again after winning the concurrency gate: the custom field (default `AI Agent`)
  must still equal the queued value, and the dependency gate must pass. The dependency gate blocks on open issues linked
  by the configured verbs (defaults: `depends on`, `parent for`), leaves the issue queued, comments the blockers once,
  and re-evaluates after `recheck_timeout`. An action that sets `dependencies.settle_parked: true` (default `false`)
  treats an open blocker whose custom field holds that action's needs-review or failed value as settled: it does not
  block, and the run receives the keys of the parked blockers so its result can report them as parked. The shipped
  `audit-run` action sets it, so a daily parent run proceeds when a per-target subtask is parked instead of waiting
  for a person to un-park it.

- **SPEC-3.3.3**: CI in-flight cap: after the dependency gate, a pickup is deferred while
  `concurrency.max_ci_in_flight_per_repo` of the repo's other open agent PRs have CI `pending`: the issue stays queued,
  no attempt is consumed and nothing is cloned. A PR whose status lookup fails is logged at `warn` and not counted,
  and a store or forge read failure lets the pickup proceed. `0` disables the cap.

- **SPEC-3.3.4**: Pre: set the field to working and `State` to the in-progress value, optionally set `Assignee`, then
  `git clone --depth 50` and, unless `native.youtrack.install_hooks` is `false` (default `true`), install the
  repo's own git hooks by running the action's install-hooks command (`SPEC-3.3.33`) so a commit or push that fails
  the repo's local checks is blocked locally, not only caught later by CI. Hook install is
  best-effort: a run with no install-hooks command configured (`SPEC-3.3.34`) is left unchanged, and a command that
  cannot start is an incomplete configuration (`SPEC-3.3.35`) and does not stop pickup. `install_hooks: false` skips the install entirely and logs the skip at `info`, naming
  the action and the issue key; this does not affect the `SPEC-3.3.20` through `SPEC-3.3.25` verification gate, which still runs the
  repo's checks independently of any installed hook.

- **SPEC-3.3.5**: Claude works in the local clone; the runner pushes the result (see SPEC-3.3.8 through SPEC-3.3.19). The agent may create issues in
  `write_projects` (default: the triggering issue's project), linked `relates to` / `depends on` / `is required for`,
  never as a subtask.

- **SPEC-3.3.6**: `native.youtrack.privacy.forge.repo` holds two blocks, `public` and `private`. Each has three booleans:
  `remove_private_references`, `include_system_references` and `include_ac`. Each run uses the block for the target
  repository's visibility (SPEC-3.3.27). The defaults are:

  | Option                      | `public` | `private` |
  | --------------------------- | -------- | --------- |
  | `remove_private_references` | `true`   | `false`   |
  | `include_system_references` | `false`  | `true`    |
  | `include_ac`                | `false`  | `true`    |

  SPEC-3.3.28 through SPEC-3.3.30 define the options. The key `repo_tracker_refs` is not part of the schema.

- **SPEC-3.3.7**: Finalize runs on every path and is the only place external mutations happen. Every path first applies SPEC-3.3.8 through SPEC-3.3.19, then:
  - marker file `.claude-run-needs-review`: commits pushed, field set to needs-review, no PR, `Needs-Info` tag added (name
    configurable under `tags.needs_info`), attempt not counted.
  - marker file `.claude-run-no-code-change`: field set to `states.no_code` (default: the done label), marker text posted
    as a comment, no PR. Any commits the attempt made are pushed.
  - success with commits: a draft PR is created (branch strategy `branch` by default, `agit` opt-in), then the
    verification gate (`SPEC-3.3.20` through `SPEC-3.3.25`) runs before any review session; a gate failure sets the field to failed, leaves
    the PR draft, sets the PR row's `failed` flag (`SPEC-3.3.8` through `SPEC-3.3.19`) and starts no review session, so none is billed.
    Only a passing gate (or a clone with no gate command) reaches the review session below. A fresh read-only review
    session then runs, and a pass marker
    `.claude-run-review-pass` promotes the PR to ready and sets the field to code-review. A fail marker
    `.claude-run-review-fail` or no verdict keeps the PR draft, posts the findings on the PR and the issue, and sets
    the field to queued (below the attempt cap) or needs-review. An audit action (`prompt_preset: audit`) differs on
    a fail marker: one follow-up issue is filed through the run-scoped issue-write audit, the PR is promoted, the
    findings are still posted on the PR and the issue, and the field is set to code-review, not queued. A follow-up
    issue's own fail marker, or a failure to file the follow-up, keeps the draft disposition above (the latter always
    parks at needs-review).
  - hard failure: commits pushed, field set to failed. A push or PR-create failure with a recorded open PR below the
    attempt cap requeues instead.
  - timeout or cancel: the final push in SPEC-3.3.8 through SPEC-3.3.19 runs; the checkpoint push (every 60 seconds while `claude` runs) is the
    backstop if the runner dies first. A draft PR is opened and the issue lands in needs-review.

#### Push invariant

- **SPEC-3.3.8**: Every attempt that produces one or more commits ends with them on a branch on the forge, on every path: success, hard
  failure, timeout, cancel, needs-review, no-code-change and failed review. A run is never recorded finished while its
  commits exist only in the local clone.

- **SPEC-3.3.9**: The branch name is deterministic per issue, so a requeued issue continues the same branch. A pushed branch does not
  imply a PR; PR creation follows the path rules above.

- **SPEC-3.3.10**: A failed final push is a failure: non-zero exit, field set to failed, a `run_events` row naming the branch and the
  redacted git error. It is never reported as success.

- **SPEC-3.3.11**: Every runner push of an agent's feature branch (checkpoint, branch-strategy create-PR push, and the final push above)
  always uses `--no-verify`: the repository's own `pre-push` hook never runs on a runner push. The SPEC-3.3.20 through SPEC-3.3.25
  verification gate is the sole post-agent full-suite check.

- **SPEC-3.3.12**: A fresh clone carries the remote's tags, so a repository check that reads tags gives the same verdict in a
  run as on a developer machine.

- **SPEC-3.3.13**: The runner never sets `State` to done. A tracker-side workflow resolves the issue when its PR merges
  (`docs/yt-workflow-resolve-on-pr-merge.js`). The legacy `states.state_done` key is deprecated and ignored (a
  load-time warning names it); loading still succeeds so an existing action file keeps working.

- **SPEC-3.3.14**: Optional `automerge` (default off): merge and set the field to done once checks pass. Finalize never polls for this;
  a reconciler every 300 seconds and action-success webhooks drive the decision for recorded agent PRs. Finalize makes
  at most one status read, bounded by `automerge.finalize_status_timeout_secs` (default 10, `0` skips it), right after
  promoting a successful run's PR: a PR already green, not behind base and mergeable merges in the same tick; any other
  answer, error or timeout leaves it at Code Review for the reconciler and webhooks. The reconciler, the merge-event
  consumer and the success consumer belong to the synthetic action `automerge` (SPEC-3.5.1): they stop on global
  pause or on `automerge`'s own pause, never on `webhook-triage`'s. A reconciler pass skipped by a pause logs at
  `warn` and records a warning event on the pausing action, once per hour while it repeats unchanged, so a held merge
  is visible; on resume the next pass re-checks every recorded open agent PR. The legacy
  `wait_seconds` / `check_interval_seconds` keys are deprecated and ignored (a load-time warning names them); loading
  still succeeds so an existing action file keeps working.

- **SPEC-3.3.15**: Finalize never makes this status read, and never merges, when the same finalize call just promoted the PR from
  draft (`Forge::mark_pr_ready` reports it was a draft before the call): a repo whose required checks skip on draft
  PRs leaves only completed-but-skipped runs on the head SHA until the forge's own "ready for review" event starts
  the real ones, so a read made right after promotion could see nothing but that stale, skipped evidence and merge a
  PR whose checks never actually ran. The PR is left at Code Review for the reconciler and webhooks, which read
  again once the real runs exist.

- **SPEC-3.3.16**: Automerge separates a behind-base PR (its branch is simply behind its base, `behind_base: true`) from a real
  conflict: when the up-to-date setting (`SPEC-4.4.18` through `SPEC-4.4.26`) resolves to `require`, a green, behind-base PR is updated through the forge's update-branch endpoint, which retriggers CI, and a
  later success event re-evaluates and merges once that run goes green; a PR whose checks are green but the forge
  still reports it not mergeable (`mergeable: false`) gets a `/claude` conflict-resolution run, as does a non-WIP
  runner PR whose checks failed and that reports `mergeable: false`; a PR with no run to send is left at Code Review
  for a human, as is a merge call that fails after the mergeable check passed. A Forgejo WIP PR reports
  `mergeable: false` whether or not it conflicts, so it is routed only when `fj` reports `conflicted: true`, under the same per-PR bound as any other PR. The conflict run clones the head
  branch with the base branch's full history, so the merge base is present. When the behind-base update
  itself fails because of a merge conflict, the runner dispatches the same `/claude` conflict-resolution run instead
  of leaving it to a human. Conflict-resolution runs are bounded per PR, not per head commit: at most
  `webhook_comment.agent_conflict_resolve_attempts` (default 2) across the PR's life, one at a time (a dispatched run
  blocks the next until it finishes or its stamp is older than the listener's timeout plus 900 seconds). A resolve
  run never pushes a file the merge left unmerged or that still carries a conflict marker. Once every attempt is
  spent and the PR still conflicts, the issue gets one delivery-blocked comment (reason `unresolved-conflicts`)
  naming the files the last attempt could not resolve, and AI Agent moves to the action's delivery-blocked label. When the forge reports no `behind_base` at all, automerge takes no merge action:
  on Forgejo this means the runtime's `fj` predates the `behind_base` field and a human must act; on GitHub, `mergeStateStatus` is
  still `UNKNOWN` (computed lazily after a push) and the reconciler re-checks on its next pass. Each of these
  outcomes posts one comment naming the reason. The behind-base update runs only when the repo is below the
  `concurrency.max_ci_in_flight_per_repo` cap and no other PR's branch update on the repo is still in CI, and the
  same gate holds a conflict-resolution dispatch; otherwise it is deferred with no comment, and the next success event or reconciler pass asks again.

- **SPEC-3.3.17**: A `Failed` outcome blocks automerge. Every `Failed` outcome in the `SPEC-3.12.1` through `SPEC-3.12.10` table whose issue has a recorded PR
  (`agent_pull_requests`, SPEC-3.5.14 through SPEC-3.5.18) sets that row's `failed` flag, including a gate failure (`SPEC-3.3.20` through `SPEC-3.3.25`). While the flag
  is set, automerge takes no action on the PR on the webhook decision path or the periodic reconciler: no branch
  update, no conflict-resolution dispatch, no merge and no comment, whatever the PR's draft, mergeable, behind-base or
  CI state and whoever changed its draft status. Each skip is logged at `info` naming the issue key and the PR number.
  The flag is cleared only when a later run for the issue ends in Code Review; a re-queue continues the same PR (SPEC-3.3.8 through SPEC-3.3.19)
  and does not clear it by itself. A person merging the PR by hand is unaffected.

- **SPEC-3.3.18**: Targets: `forgejo` (`base_url`, `token_ref`, `pr_strategy`) and `github` (`hosts`, `mcp_endpoint`, `token_ref`). A job
  whose repository host is `github.com` or listed in `github.hosts` uses the GitHub backend; any other host uses `fj`.

- **SPEC-3.3.19**: Prompt: `prompt` overrides; otherwise `prompt_preset` is `default` or `audit`.

#### Verification gate

- **SPEC-3.3.20**: Before the runner records an attempt as successful, it re-runs the repository's own check entrypoint in the
  clone itself, rather than trusting the agent's own report that checks passed: the action's check command
  (`SPEC-3.3.33`), or no command at all when none is configured (`SPEC-3.3.34`). This runs after the final push (`SPEC-3.3.8` through `SPEC-3.3.19`), so the
  commits this run produced are already on the branch before the gate's own verdict is known. It runs before the
  post-success review session (`SPEC-3.12.4`), which starts only after the gate passed or no gate command
  existed.

- **SPEC-3.3.21**: A non-zero exit from the chosen command is recorded as a failure, never reported as success. The command's own
  output (combined stdout and stderr, escape-stripped and redacted, capped at 1 MiB keeping the front rather than
  the tail, unlike `append_stdout_tail`) is written to its own file beside the attempt's stream log and one
  `error`-level `run_events` row is recorded naming it, but the output itself is never posted on the PR or the
  issue; the comment names the command that failed and links the stored file (`SPEC-4.3.32` through `SPEC-4.3.37`) instead of claiming it
  is attached to the run record. A write failure is logged and named in the comment in place of the link, so the
  comment never claims a link that does not work. The PR the push already opened stays a draft. A gate that could
  not even be started (the command failed to spawn) carries a short cause instead of output, and that cause IS
  posted, fenced, since it is a reason rather than the command's own output.

- **SPEC-3.3.22**: Base-branch comparison. When the gate fails with command output, the runner runs the same command once in a separate
  checkout of the base branch tip, so a failure the diff did not cause is distinguishable from one it did. The failure
  comment states exactly one of: the base branch fails the same command (the failure may not come from the diff), the
  base branch passes it, or the base check could not run, with the cause. The base run's output is stored in the same
  file as the gate's own, after a section header naming the base branch, and each section is redacted,
  escape-stripped and capped at 1 MiB keeping the front, exactly as above. The base result never converts a gate
  failure into a success and never changes the outcome (`Failed`, `SPEC-3.12.1` through `SPEC-3.12.10`). A base run that cannot start, or
  whose output cannot be stored, is logged at `error` naming the issue key and is named in the comment, never read as
  "the base branch passes". A gate that could not start runs no base check, and neither does a clone with no gate
  command.

- **SPEC-3.3.23**: A report that the checks passed must name the command that actually ran (the configured check command, or that
  no check command is configured and no command ran); a report naming no command is not evidence the checks passed.

- **SPEC-3.3.24**: A file change a failing check requires is allowed in the diff and is justified in the PR body; the gate checks the
  state of the clone after the agent's own commits, not whether the agent's diff was minimal.

- **SPEC-3.3.25**: The clone's own commit hooks (`SPEC-3.3.1` through `SPEC-3.3.26`'s install-hooks step) already run locally on every commit; the
  `pre-push` hook never runs on a runner push (`SPEC-3.3.8` through `SPEC-3.3.19`). This gate is independent of both and runs even when the
  clone has no hooks installed, or no install-hooks command is configured.

- **SPEC-3.3.26**: Superseded by `SPEC-3.17.16`.

- **SPEC-3.3.27**: At the start of every run, before the prompt is built, the runner asks the forge whether the target
  repository is public, through one `Forge` method that every forge backend implements (Forgejo, GitHub, and any
  backend `SPEC-8.2.2` resolves). The answer is public, private or unknown. A failed check is unknown. It is logged at
  `warn` naming the repository and the cause, and the run's first tracker comment states that visibility could not be
  determined and the `public` block was used. A public or unknown repository uses the `public` block, and a private
  one uses the `private` block. The answer is not cached across runs.

- **SPEC-3.3.28**: When the selected block has `remove_private_references: true`:
  1. The built-in prompt gains a step forbidding any internal tracker reference in repo-visible text: branch names,
     commit messages, code, comments, the PR title and body, and forge comments the agent writes.
  2. Every push the run makes (the checkpoint push and the final push, SPEC-3.3.8 through SPEC-3.3.19) is preceded by a
     scan of the branch name, every commit ahead of base and, for the final push, the PR title and body, for a tracker
     reference. A tracker reference is a whole-token match of `[A-Z][A-Z0-9]*-[0-9]+`. No other entity (host names,
     paths, names, secrets) is scanned.
  3. The scan accepts what the runner itself writes under SPEC-3.3.29 and SPEC-3.3.30, and rejects any other tracker
     reference.
  4. A hit aborts the run: nothing further is pushed, no PR is opened, and the issue is parked Needs Review naming the
     offending text and where the unpushed work is preserved.

  When it is `false`, the prompt carries no such step and no scan runs.

- **SPEC-3.3.29**: A system reference is a runner-written reference to the tracker or to the runner: the issue key
  block (SPEC-8.7.6) and the runner instance URL, in PR text and in forge comments. `include_system_references`
  controls only what the runner writes, and it works independently of `remove_private_references`. When true, the
  runner writes system references. When false, it writes none. Either way, the triggering issue still receives its PR
  link through the runner's own tracker comment, and the CI-fix webhook still finds the owning issue through
  `agent_pull_requests.issue_key`.

- **SPEC-3.3.30**: When the selected block has `include_ac: false`, the runner writes no acceptance-criteria checklist
  to the forge. When it is `true`, the PR body carries a task-list checklist. It holds every acceptance criterion of
  the issue as read at the start of the run, then each further item the agent recorded as necessary. Checked state is
  the agent's final checklist, which the agent reports through a file in the workdir named in the prompt. When the same
  block also has `remove_private_references: true`, `include_ac: true` declares the criteria not private, and the scan
  of SPEC-3.3.28 exempts the list. A re-queued run keeps the list unchanged. It rebuilds the criteria part from the
  current issue body only when the body's criteria differ from those the list was built from, and a re-queue after that
  follows the current body.

- **SPEC-3.3.31**: An action with no tracker source writes no key block and no tracker reference, and the options of
  SPEC-3.3.28 and SPEC-3.3.29 that concern tracker references have no effect on it.

- **SPEC-3.3.32**: The runner's code, its built-in prompts and its messages invoke or name only programs outside the audited
  repository: the required binaries `git`, `fj`, `gh`, `yt`, `claude` and `nu` (the path of `nu` and `claude` is
  overridable as today), and system programs such as `docker`, `make`, `bash`, `sh`, `python`, `gcc`, `ldd` and `chmod`. It never
  names a program, recipe, script or tool that belongs to one repository: a task runner or its recipes, or that
  repository's check, lint, format, spell-check or test commands. Those come from configuration (`SPEC-3.3.33`).

- **SPEC-3.3.33**: A youtrack action (including `audit-run`) takes two repository commands: the check command, used by the
  verification gate (`SPEC-3.3.20` through `SPEC-3.3.25`), the base-branch comparison (`SPEC-3.3.22`) and the prompt, and the install-hooks
  command (`SPEC-3.3.4`). The action keys `native.youtrack.check_command_env` and
  `native.youtrack.install_hooks_command_env` each name the environment variable that holds the command; the action
  never holds the command itself, and no GUI field or `config.toml` key does either. When a key is absent the runner
  reads `CLAUDE_RUN_CHECK_COMMAND` or `CLAUDE_RUN_INSTALL_HOOKS_COMMAND`. Neither command has a default value. The
  value is one command line: the runner splits it with POSIX shell-word rules and runs it directly with the clone as
  the working directory and no shell. A non-zero exit is a failure.

- **SPEC-3.3.34**: A command with no `*_env` key whose default variable is unset is disabled, and the run says so:
  the log, a run event and the tracker comment state that no check command is configured, and the runner never reports
  that checks passed when no command ran. A disabled install-hooks command is skipped and logged at `info`, naming the
  action and the issue key. A variable that is set but empty or unparsable stops the daemon at start, naming the
  variable and the action.

- **SPEC-3.3.35**: The runner does not probe for recipes or binaries first; it runs the command. When the program cannot
  start (the operating system reports it as not found, not executable or in an invalid format), or when a `*_env` key
  names an unset variable, the result is an incomplete configuration, not a check failure. The cause names the action,
  the key or variable, the command and the operating-system cause, for example "Incomplete configuration:
  `CLAUDE_RUN_CHECK_COMMAND` runs `make`, which was not found." It is logged at `error` naming the issue key, recorded as
  a run event and posted in the tracker comment, and it is never recorded as a pass. For the verification gate the
  attempt ends `Failed` and the PR stays a draft, as in `SPEC-3.3.21`. For install-hooks it is logged at `warn`, posted in
  the tracker comment, and pickup continues. A command that starts and exits with any non-zero code, including 127, is
  an ordinary failure with its output.

- **SPEC-3.3.36**: The built-in prompt tells the agent to run `{{check_command}}`, rendered from the action's check
  command, and omits that step when the check command is disabled. Step classification follows `SPEC-3.14.5`.

- **SPEC-3.3.37**: Tests that exercise the gate, the hook install or the step classification set the command variables to
  stub scripts in a temporary directory and need no task runner. Tests may use system programs such as `sh` and `chmod`.

### 3.4 Closed-issue summary action (`kind: closed-issue-summary`)

- **SPEC-3.4.1**: Starts no Claude session and clones nothing. For each nominated parent issue (`parents`, plus issues matching `query`), it
  lists issues resolved in the last `window_days` across `projects`, renders counts and a per-project listing, files the
  report as a new issue in `report_project` (default: the parent's project), links it with `link_type`, and posts a hidden
  marker comment (`Report-Window:`) on the parent so one report is filed per window.

### 3.5 CI-failure webhook

- **SPEC-3.5.1**: Accepts Action-run deliveries (Forgejo `action_run_*`, GitHub `workflow_run`). Only a failure for an allow-listed
  repository is processed. A `success` or `recover` action goes to the automerge pipeline. A `pull_request` delivery
  with action `closed` reconciles recorded agent PRs; other PR actions are acknowledged and dropped. Each delivery
  belongs to one synthetic action, whose pause gates it (SPEC-4.4.8): a `success`/`recover` Action-run delivery and a
  `pull_request` delivery belong to `automerge`; every other delivery, failure triage included, belongs to
  `webhook-triage`. Pausing `webhook-triage` therefore stops triage and minting but never automerge.

- **SPEC-3.5.2**: Processing: fetch the job logs (`fj actions logs`), redact secrets, fingerprint the failure (SPEC-3.5.14 through SPEC-3.5.18), match or store it
  in `ci_failures`, then triage into a bucket (SPEC-3.5.8 through SPEC-3.5.13) and act (an issue is created only while
  `webhook.mint_issues` is true, SPEC-4.4.44):
  - `code_fix`: create a tracker issue; set the queued value only when `webhook.queue_fix_issues` is true.
  - `auto_fix`: set only by a deterministic detector (the `cargo-fmt` signature) when the failing branch has no open
    PR; skipped when `mint.detect_fixable.enabled` is false.
  - `human_action`: create an issue assigned to `mint.human_assignee` when set, no queue.
  - `transient`: no issue. An infrastructure failure kind is stored on the failure row.

- **SPEC-3.5.3**: Branches matching `mint.bot_branch_prefixes` (default `renovate/`) never route to `code_fix` or `auto_fix`.

- **SPEC-3.5.4**: `mint.bot_logins` is not a mint-time loop guard: loop safety is the open-PR routing below, decided from the
  `agent_pull_requests` store (SPEC-3.5.14 through SPEC-3.5.18) before a failure on the agent's own PR ever reaches the mint. `bot_logins` is
  read only by the comment-command webhook (3.6). Open-PR routing: a failure on the agent's own open PR requeues its
  issue until `webhook.agent_pr_fix_attempts` (default 3) is reached, then the issue is set to needs-review, except
  that a failure whose failing tests overlap none of the earlier attempts' on that PR gets one more attempt, up to
  `webhook.agent_pr_fix_attempts_hard_cap` (default 6, at least the normal cap); with no earlier fingerprint
  or no parsed test ids it parks as before. Each re-queue writes a `run_events` row saying normal or extended, and the
  needs-review comment lists every distinct failing-test set seen on the PR; a
  failure on a human's PR is commented on that PR; a resolved match reopens as a regression, comments the run and
  its failing tests, and is re-triaged so `AI Agent` is set exactly as a freshly minted issue of that bucket would.

- **SPEC-3.5.5**: Issues are created in the project whose VCS integration claims the repository, with `mint.repo_project_map` consulted
  first and `mint.fallback_project` (default `CLAUDE`) last. State on creation is `mint.target_state` (default `To do`).
  The redacted log is attached.

- **SPEC-3.5.6**: Throttling uses the synthetic action `webhook-triage`: `webhook.max_runs_per_day` (default 20) and a per-key attempt
  counter.

- **SPEC-3.5.7**: The whole mint pipeline degrades to log-only (no tracker issue created) when no YouTrack/Forgejo/GitHub backend is
  usable, or its on-disk analysis directory cannot be created.

#### Triage classification

- **SPEC-3.5.8**: Hybrid: a cheap deterministic pass runs first and only the residue it cannot label reaches the LLM.

- **SPEC-3.5.9**: Deterministic rules, in order: a log that could not be fetched at all routes to `human_action` (never silently
  dropped as transient), naming the reason; a job the runner skipped (`Skipping job '...' due to '...'`, its
  workflow `if` guard evaluated false) routes to `transient`, since nothing ran; a `runner-unavailable` infrastructure
  condition (below) routes to `human_action`; a curated set of transient/infra log substrings (no runner available,
  registry 401/429/manifest-unknown, connection reset/refused, DNS/TLS timeouts, 502/503/504) routes to `transient`
  with no LLM call.

- **SPEC-3.5.10**: A branch matching `mint.bot_branch_prefixes` always routes to `human_action` before auto-fix or the classifier run:
  the owning bot force-pushes/rebases that branch on its own schedule, so a fix pushed there would be wiped.

- **SPEC-3.5.11**: The deterministic auto-fix detector (cargo-fmt signature) runs next, only when the failing branch has no open PR, and only when `mint.detect_fixable.enabled`; a match routes to
  `auto_fix` with no LLM call.

- **SPEC-3.5.12**: The residue goes to one tool-using `claude` session (`Read,Grep,Bash`) over the complete redacted log plus the
  failing workflow YAML, ending with a fenced JSON verdict: `code_defect` maps to `code_fix`, `needs_human` to
  `human_action`, and `flaky` / `infra` both to `transient`. An unparseable or missing verdict, or a session that does
  not complete, degrades to `human_action` and is logged; it must never become `code_fix` on its own. The session's
  Markdown report becomes the minted issue's analysis text, capped at 24 KiB.

- **SPEC-3.5.13**: Infrastructure-failure detection (a full disk, an out-of-memory kill, or an unreachable package/container registry)
  is deterministic phrase matching over the complete log, most-specific-first, case-insensitive, with cargo's own
  test-result and `failures:` lines stripped first so a test NAMED after a detector phrase can never match. The
  matched `kind` id (not the matched line or its wording) is what downstream dedupe hashes, so two differently-worded
  reports of the same host condition collapse identically; an undetected condition is the deliberately preferred
  failure mode over a false positive that would merge two unrelated code failures across branches.

#### CI-failure store and dedupe

- **SPEC-3.5.14**: `ci_failures` (one row per distinct failure, keyed on `(repo, workflow_id, job_name)`), `ci_failure_tests` (its
  failing-test fingerprint), `ci_failure_runs` (one row per sighting: commit, branch, PR number, timestamp), and
  `agent_pull_requests` (every PR the runner's own `youtrack` action opens, carrying `fix_attempts`, a `salvaged`
  flag, a `ready` flag and a `failed` flag) replace a YouTrack full-text search for dedupe: an unindexed issue is invisible to that search, and a
  failure every PR inherits from `main` would otherwise mint one issue per PR.

- **SPEC-3.5.15**: The fingerprint is the sorted, deduplicated `<target>::<test>` ids parsed from cargo test output (a target that
  failed to build or run at all, with no parsed test, contributes a bare `<target>` id), or `infra:<kind>` when the
  infrastructure detector (SPEC-3.5.8 through SPEC-3.5.13) matches, or a single normalized first-diagnostic-line signature when neither
  parses anything. A `docker buildx build` log interleaves a `#<step> <seconds> ` progress prefix onto every line of
  a `RUN` step's output; every matcher strips this prefix before it runs, so a cargo log parses to the same ids and
  the same signature whether or not it went through a buildx build. A log with any parsed `<target>::<test>` id is
  always fingerprinted by those ids even when the `runner-deadline` infrastructure condition (a harmless BuildKit
  bootstrap warning polling its own API before the build starts) also matches somewhere in the log; every other
  infrastructure kind still wins over parsed test ids unchanged. The fallback signature drops the quoted thread name
  and parenthesized thread id from a `thread '<name>' (<id>) panicked at ...` line before normalizing it, since which
  test thread panics first is random and must not change the signature.

- **SPEC-3.5.16**: A failure matches an existing `ci_failures` row by failing-test id overlap within the same `(repo, workflow_id,
  job_name)`, preferring `open` over `resolved` over `pr_only` and the newest on a tie.

- **SPEC-3.5.17**: A hidden `Dedupe-Key:` marker in the issue body (searched only by the legacy-adoption lookup, for an issue minted
  before this store existed; nothing else searches YouTrack for it) carries three hashed markers: a primary key
  `(repo, run index)` for webhook-redelivery idempotency, a secondary key `(repo, commit, workflow)` kept for
  back-compat with issues minted before the root-cause key existed, and the cross-run collapse key, which is either
  the root-cause key `(repo, branch, workflow, job, failure signature)` (falling back to `(repo, branch, workflow,
  job)` when no signature is derivable) or, when an infrastructure condition was detected, the branch-agnostic
  `(repo, workflow, job, infra kind)` key in its place: a host condition is identical on every branch and is not
  fixable on any of them, so it must collapse onto one issue across every PR branch it hits, while two unrelated code
  failures on two branches must never merge.

- **SPEC-3.5.18**: `agent_pull_requests` tracks every PR the runner's own `youtrack` action opens so a re-queued issue continues that
  same branch (SPEC-3.3.8 through SPEC-3.3.19) instead of opening a second PR, and so the open-PR loop-safety routing (3.5) can bump and read
  back a fix-attempt counter keyed on the PR rather than on a login.

### 3.6 Comment-command webhook

- **SPEC-3.6.1**: A `created` issue or PR comment from a non-bot author whose first line starts with `comment.trigger` (default `/claude`)
  and whose body is at most `max_instruction_chars` (default 4000) characters.

- **SPEC-3.6.2**: The commenter's repository permission is read with the write-scoped token and must match `allowed_permissions`
  (default `write`, `admin`; a Forgejo level also admits every higher level).

- **SPEC-3.6.3**: Open pull request: clone the head branch, run Claude with the instruction, commit, and push only when the diff is within
  `max_files` (10) and `max_lines` (300) and has no unresolved conflicts. Otherwise the commits are pushed to a side
  branch (SPEC-3.3.8 through SPEC-3.3.19), not to the PR head, and the reply says so. The commit carries `skip_marker` (default `[skip claude]`) and the configured bot identity. The outcome is posted as a PR reply.

- **SPEC-3.6.4**: Before the fix request runs, the head branch's most recent failing check run is resolved and its failing jobs' tailed
  logs are written to a scratch file as delimited, clearly-marked-as-data diagnostic context (never an instruction) so
  the fix addresses the actual CI failure; a PR with no resolvable failing run proceeds with no CI context rather than
  failing the request.

- **SPEC-3.6.5**: Plain issue: create a tracker issue carrying the instruction and a back link, set it to queued, and reply with its key.

- **SPEC-3.6.6**: Start notice: the run posts the `SPEC-3.13.1` through `SPEC-3.13.5` start comment on the PR or issue before it clones, mentioning the
  commenter, and every rejection is posted as a comment naming the reason.

- **SPEC-3.6.7**: Throttling: synthetic action `webhook-comment` with `max_runs_per_day` (20); session timeout
  `claude_timeout_seconds` (600); automerge conflict-resolution runs per agent PR
  `agent_conflict_resolve_attempts` (2).

- **SPEC-3.6.8**: Closed pull request, merged or not: a command is served, never refused for the PR's state. The run clones the PR's
  base branch, not its head branch, which may no longer exist. Claude receives the instruction as in `SPEC-4.4.35`, plus the PR's
  title, description, diff and merged or unmerged state as data, never as instructions. The run commits nothing, pushes nothing and
  opens no PR; a request that needs a file change is answered `**No.**` with that reason. The agent may create tracker issues in the
  project a plain-issue command on that repository would mint into (`SPEC-4.4.36`), linked as in `SPEC-3.3.5`, each with a back link
  to the PR. After the session the runner sets `State` and then `AI Agent` to the queued value on each issue the run created; the
  agent sets neither. The reply names every created key, or states that none was created; a failed create or queue write is named
  in the reply and is never read as success. All other rules of `SPEC-3.6.1` through `SPEC-3.6.7` apply. A synthetic
  (runner-dispatched) command on a closed PR runs no `claude`, posts no reply and is logged at `info`.

- **SPEC-3.6.9**: A named command is an instruction whose first line, after `comment.trigger`, is exactly one of
  `resolve-conflicts`, `fix-checks` (alias `fix-check`) or `implement`, compared without regard to case. Later lines are
  extra context for the command. Any other instruction is free-form and is not affected by `SPEC-3.6.9` through
  `SPEC-3.6.14`. The help reply lists every named command and the threads it runs on.

- **SPEC-3.6.10**: A named command posted on a thread it does not run on, or whose precondition fails, is answered
  `**No.**` with the reason. It runs no `claude`, creates no issue and pushes nothing. A precondition that cannot be read
  is answered `**Blocked.**` with the cause and is never read as met or as "nothing to do".

- **SPEC-3.6.11**: `resolve-conflicts` runs on an open pull request. It merges the pull request's base branch into the
  head branch and resolves every conflict. A pull request already up to date with its base is answered `**No.**`. A file
  left unmerged or carrying a conflict marker is never pushed. The push gate of `SPEC-3.6.3` applies.

- **SPEC-3.6.12**: `fix-checks` runs on an open pull request. It collects every failed check on the head commit, not only
  the most recent run, and passes each failing job's tailed log to Claude as data (`SPEC-3.6.4`). No failed check is
  answered `**No.**`, naming any check still pending. A failed check whose log cannot be read is named in the reply; if
  no log can be read, the reply is `**Blocked.**`. The reply states which checks the run addressed and which it did not.
  The push gate of `SPEC-3.6.3` applies.

- **SPEC-3.6.13**: `implement` runs on a merged pull request whose head branch is `specification`. The agent creates one
  implementing issue that names every requirement id the pull request added or changed, describes any requirement it
  removed, and links back to the pull request. Before creating it, the runner verifies that each named id is present on
  the default branch and each removed requirement is absent from it. Project, linking and queueing follow `SPEC-3.6.8`.

- **SPEC-3.6.14**: `implement` creates at most one issue per pull request. A repeat command replies with the existing key
  and creates nothing.

### 3.7 Pause, cancel and readiness

- **SPEC-3.7.1**: Global and per-action pause are stored in the database and survive restart. Paused webhook deliveries are acknowledged
  with 2xx and dropped; paused scheduling skips pickup. A run already dispatched re-checks the global-pause flag at
  each per-job checkpoint (TTL-cached, ~1.5s), separately from the up-front scheduler check, so a pause taken mid-run
  stops it from picking up further new jobs without waiting for the whole run to drain; the job already executing
  finishes normally. A read failure of that flag is treated as not-paused and logged, so a transient DB error never
  silently halts the daemon. When a run is stopped mid-flight, its exit code names which axis stopped it: `exit::PAUSED`
  (1) when a global pause tripped it, `exit::LOGIN_REQUIRED` (8) when only the login-required axis did; an operator
  cancel (130) wins over both, and a global pause wins over a login-required trip when both hold during the same run.

- **SPEC-3.7.2**: `cancel` stops an in-flight run by id through the daemon: it trips a per-run cancellation token held
  in a process-wide registry (no cross-process cancellation; only a run inside the same daemon process can be
  cancelled). Tripping it, in order: the in-flight `claude` child, or a running script step (`SPEC-3.2.13`), is sent
  SIGTERM then, after a grace period, SIGKILL to its whole process group (3.2); the job still in flight runs its `post`
  phase with a synthesized cancelled result; the run loop stops dispatching further jobs, and a job still waiting for a
  concurrency permit stops without waiting for one, and finalizes with exit code 130.

- **SPEC-3.7.3**: Readiness has two not-ready kinds: `no_credential` and `login_required`. A credential counts, in this order: an
  agent-config-dir `.credentials.json` file (the host login, or one a container `/setup` sign-in wrote), a stored
  Anthropic API key (Settings -> Auth), or `ANTHROPIC_API_KEY` in the daemon's own environment; none of the three
  present is the `no_credential` kind. The login-required axis, once tripped, overrides a credential that is
  otherwise still present on disk, since an expired or revoked login does not delete `.credentials.json`. While login
  is required, scheduling stops, webhook deliveries are acknowledged and dropped with a `run_events` row, and runs
  stop picking up jobs (exit code 8). The Settings page can run an interactive Claude sign-in through the daemon.

- **SPEC-3.7.4**: A stored Anthropic API key, or else `ANTHROPIC_API_KEY` from the daemon's own environment, is exported as
  `ANTHROPIC_API_KEY` to every `claude` child and to the status probe (`SPEC-7.4.1`). While one is present, the key is
  the credential the child is given, whether or not a `.credentials.json` login also exists, and readiness, the
  banner and the logs treat it as the credential in use.

- **SPEC-3.7.5**: Every `login_required` trip records its source: `api_key` when the failing invocation or probe was given an API key
  (`SPEC-3.7.4`), `login` otherwise. The source is logged at `error` with the trip, appears in the banner and in
  `not_ready_reason` on `/api/status`, and is named in the `run_events` row of a dropped delivery. For `api_key` the
  banner names the key as the failing credential and tells the operator to replace or remove it (`SPEC-4.3.62`,
  `SPEC-4.3.63`); it does not tell them to sign in again. A trip with source `api_key` is cleared only by a key save
  that passed its check, by removing the key, or by a daemon restart with a changed environment; a probe reporting
  `loggedIn: true` never clears it, because the probe does not validate an externally supplied key. A trip with source
  `login` clears as before, on a verified sign-in (`SPEC-7.5.5`) or a probe reporting `loggedIn: true`.

- **SPEC-3.7.6**: A run of a `youtrack` action can cancel one of its jobs without cancelling the run. Each job holds its
  own cancellation token, a child of the run's token, registered by run id and job key while the job is in the run's
  batch. Tripping a job's token stops only that job: a job that has started goes through the steps of SPEC-3.7.2 for
  that job alone (its `claude` child is terminated, its `post` phase runs with a synthesized cancelled result, and no
  attempt is counted); a job still waiting for a concurrency permit stops without starting and leaves the issue's field
  at its queued value, with no attempt used. The run keeps dispatching its other jobs and finishes with the exit code it
  would otherwise have, and the cancelled job's outcome records the cancel. Cancelling the run still cancels every job.
  A per-job cancel of a job that is not in the run's batch (it finished, it was never in the run, or the run is not in
  flight) is a no-op whose response names the reason; a per-job cancel of a run of any other action kind is refused,
  naming the kind. A per-job cancel, like a run cancel, stops only a job of this instance (SPEC-3.17.22).

### 3.8 Garbage collection and retention

- **SPEC-3.8.1**: All sweeps are DB-backed settings, enabled by default flags in each section, and run at serve start and hourly.

#### Workdir GC

- **SPEC-3.8.2**: Preserved or aside workdirs under `workdirs/<source>/<key>` older than `retention_days` (14), measured from the
  directory's last-modified time, are deleted. A workdir whose mtime is unreadable or newer than "now" is treated as
  age zero (kept).

- **SPEC-3.8.3**: A workdir holding unpushed commits, a dirty tracked/untracked tree, or a stash violates SPEC-3.3.8 through SPEC-3.3.19; it is kept past
  `retention_days` until the longer `unpushed_hard_cap_days` (60), and logged as a defect, never treated as normal.
  Past the hard cap it is deleted even with local-only work still inside it.

- **SPEC-3.8.4**: A filesystem error deleting one directory is logged and that directory is skipped; the pass continues sweeping the
  rest rather than aborting.

- **SPEC-3.8.5**: A `target/` directory inside any workdir older than one day is removed even when the workdir itself is kept
  (`SPEC-3.10.6`).

- **SPEC-3.8.6**: A per-repo shared Cargo target directory over `cargo_cache.max_bytes_per_repo` is deleted once no run for that repo
  is in flight (`SPEC-3.10.7`).

#### Stream-log, snippet and webhook-log age sweeps

- **SPEC-3.8.7**: Per-attempt files under `logs/<action>/streams/` older than `retention_days` (30) are deleted: the main attempt log
  (`<key>-attempt-<n>.jsonl`), the post-success review session's own log (`<key>-attempt-<n>-review.jsonl`), the
  SPEC-3.16.3 evidence file (`<key>-attempt-<n>-review-evidence.md`), the SPEC-3.3.20 through SPEC-3.3.25 gate's stored output
  (`<key>-attempt-<n>-gate.log`, written only when the gate failed), and each one's SPEC-3.12.10 `-retry`
  sibling. A file whose `(action, job_key)` pair is still in flight (joined from `run_inflight_jobs` to runs that have
  not ended) is kept regardless of age, because age alone is not evidence a run has finished. A file matching none of
  those shapes is not a run's own file; it is swept on age alone without the in-flight check, and logged at `warn`
  naming it so a new unswept kind is findable.

- **SPEC-3.8.8**: `snippets/<action>/<job_key>/` directories older than `snippet_retention_days` are deleted the same way, reusing the
  exact in-flight set the stream-log sweep reads; a failed read of that set skips both sweeps, since sweeping with an
  empty set would delete a live run's own stream log or snippet directory.

- **SPEC-3.8.9**: Files directly under `webhook-logs/` older than `webhook_log_retention_days` are deleted by age alone, with no
  in-flight guard: a webhook run is not a scheduled job and never appears in `run_inflight_jobs`. Only files directly
  under the directory are considered; a subdirectory (the mint classifier's own per-event working directory) is never
  descended into or deleted by this sweep.

#### Size-bounded logs

- **SPEC-3.8.10**: `logs/daemon.log`, each `logs/<action>/<output.file>`, and `logs/usage.jsonl` are append-forever files with no
  per-unit-of-work age to expire, so each is bounded by SIZE instead: past its configured ceiling (`daemon_log_max_bytes`,
  `output_file_max_bytes`, `usage_log_max_bytes`; `0` disables a ceiling) the file is rolled to one `<name>.1`
  predecessor holding the full prior content, then truncated in place back to its newest half, cut at the first line
  boundary inside that half so every retained line is whole.

- **SPEC-3.8.11**: The truncation is in place, never a rename: `daemon.log` is held open for append, and a rename would leave new
  writes landing in the predecessor while the live file stayed empty.

- **SPEC-3.8.12**: A predecessor (`<name>.1`) is itself never rolled over into a second generation.

- **SPEC-3.8.13**: A missing file is silent and uncounted (the daemon may not have run yet, or an action may have logged no output);
  any other error bounding a file is logged and that file is left as-is, and the pass continues to the rest.

#### DB retention

- **SPEC-3.8.14**: Rows older than `retention_days` (180), by their stored `ts`, are deleted from `job_outcomes`, `run_events`,
  `ci_failure_runs` and `claude_invocations`. Each pruned table has a single-column index on `ts` so the cutoff
  predicate seeks rather than scans. `run_summaries` rows are pruned the same way by `ended_at`, except that each
  origin's newest row is kept so the next `seq` never restarts, and `peer_claims` rows after 24 hours by `claimed_at`, and `peer_work_events` rows after 24 hours by `received_at`
  (`SPEC-3.17.1` through `SPEC-3.17.22`).

- **SPEC-3.8.15**: `ci_failures`, `ci_failure_tests` and `agent_pull_requests` are never pruned by this sweep: a resolved failure or a
  merged PR must still be matchable against a regression months later, so only the per-sighting/per-invocation
  history tables above are bounded by age.

- **SPEC-3.8.16**: The default `retention_days` stays `>=` the longest reporting range the web UI exposes (90 days), so a bounded
  report is never silently truncated by the prune running ahead of it. A save that enables the sweep with
  `retention_days` below that same 90-day floor is rejected outright, not just defaulted away from, so the floor
  holds for every saved value, not only the shipped default.

#### Docker volume GC

- **SPEC-3.8.17**: A named volume in the sidecar's Docker daemon that no container currently references and that is older than
  `volume_retention_days` (3), measured from Docker's own `CreatedAt` (Docker records no last-used time), is removed.
  A `buildx_buildkit_*` state volume is kept at any age; recreating buildkit's own cache costs far more than the disk
  it uses.

- **SPEC-3.8.18**: When the Docker daemon cannot be reached (including `DOCKER_HOST` unset), the pass is skipped and logged, and
  nothing is removed; this is never reported as a clean sweep.

- **SPEC-3.8.19**: A remove Docker refuses because the volume is now in use (a race between listing and removing it) is logged and the
  volume is left in place; any other remove failure is logged and the pass continues to the rest. Neither `--force`
  nor `--all` is ever passed: Docker's own in-use refusal is the safety net this sweep relies on, and `--all` has no
  age filter.

- **SPEC-3.8.20**: A save setting `volume_retention_days` below 1 is rejected: Docker records no last-used time, so a 0-day window
  would remove a volume a session created moments ago while its container sat between restarts.

- **SPEC-3.8.21**: The sidecar's total Docker storage is also bounded by `docker_gc.max_bytes` (`SPEC-3.11.1` through `SPEC-3.11.6`).

### 3.9 Run comment footer

- **SPEC-3.9.1**: Every runner-posted comment (job-lifecycle comments on the paths of section 3.3, including SPEC-3.3.8 through SPEC-3.3.19,, the closed-issue summary's marker comment,
  the dependency-gate blocker comment, the attempt-cap comment, webhook replies) appends a footer rather than relying on
  callers to build one themselves:

  - A `Run:` line linking back to the run: `<public_url>/runs/<id>` for a run-level comment, or
    `<public_url>/runs/<id>/jobs/<key>/attempt/<n>` for a comment about one job's attempt. `public_url` is resolved
    independently of SMTP configuration, so the footer still links out when SMTP is unset or broken; when it is unset
    the line instead names `CLAUDE_RUN_PUBLIC_URL` as missing, with the run id and attempt still stated in words. When
    no run id is available at all (a daemon-restart reconcile, or the run row itself failed to open) the line says so
    explicitly rather than being omitted.
  - `Started:`, `Finished:` (RFC 3339, second precision) and `Duration:` (`<minutes>m <seconds>s`, or `<seconds>s` under
    a minute) lines, computed from the attempt's or run's own start time and "now" as the finish time.
  - A `Source:` line naming the action that produced the comment, e.g. `youtrack`, `closed-issue-summary`, `ci-failure-webhook`, `comment-webhook`, `automerge-reconciler`, `push-comment`. Each call site passes a non-defaulting `source: &'static str`, so a new path that forgets to set it fails to compile.
  - `Source:` and `Trigger:` lines naming the action and what started the work (`SPEC-3.13.1` through `SPEC-3.13.5`), and the numbered step
    list of `SPEC-3.15.1` through `SPEC-3.15.8` for any comment about an attempt.

### 3.10 Shared Cargo target directory

- **SPEC-3.10.1**: A run clones its repo into a fresh workdir, so a Rust repo starts with an empty `target/` and rebuilds every
  dependency. Runs of the same repo share one compiled-dependency cache instead.

1. **SPEC-3.10.2**: **Purpose.** Cargo keys each dependency artifact by package, version, features, profile and compiler version, so two
   clones using the same dependency versions reuse the same compiled output in one target directory.

2. **SPEC-3.10.3**: **Location.** For each repo the runner owns `<data dir>/cache/cargo-target/<repo-slug>`. `<repo-slug>` is
   `<owner>__<repo>` taken from the clone URL path, lowercased, with every character outside `[a-z0-9._-]` replaced by
   `_`. Two repos never share a directory. The directory is outside `workdirs/`, so workdir GC (3.8) never reaches it.

3. **SPEC-3.10.4**: **Injection.** Every `claude` child spawned for a repo workdir, and every runner-spawned build subprocess in that
   workdir, gets `CARGO_TARGET_DIR` set to that repo's directory. A repo that is not Rust is unaffected. If the
   directory cannot be created or written, the attempt fails with the path and the OS error; the runner never falls
   back to a per-workdir `target/`.

4. **SPEC-3.10.5**: **Incremental builds.** Incremental compilation stays enabled; the runner does not set `CARGO_INCREMENTAL`.

5. **SPEC-3.10.6**: **Workdir `target/`.** A workdir's `target/` is removed when the workdir is preserved or set aside, and by the
   workdir sweep (3.8) from any workdir older than one day, including one kept for local-only work. This covers a
   `target/` left by a build that ignored the variable (for example a project that sets its own `build.target-dir`).
   Each removal is logged at `info` with the key, path and bytes reclaimed.

6. **SPEC-3.10.7**: **Bound.** Each repo directory has a size ceiling, `cargo_cache.max_bytes_per_repo` (default 60 GB; assume this
   value and revise if measurement shows otherwise). A directory over its ceiling is deleted once no run for that repo
   is in flight, on the existing GC tick, with a `warn` naming the repo, size and ceiling. The next run for that repo
   rebuilds cold.

7. **SPEC-3.10.8**: **Concurrency.** Cargo serializes builds on one target directory, so simultaneous runs of one repo take turns
   compiling; waiting is not a failure. Runs of different repos do not wait on each other.

8. **SPEC-3.10.9**: **Scope.** Docker builds the agent starts through the repository's own docker check run in the Docker-in-Docker sidecar with their
   own build cache (9). This requirement does not change them.

9. **SPEC-3.10.10**: **Visibility.** A run's start log line names the `CARGO_TARGET_DIR` it was given. The Status page (4.3) lists each
   repo directory with its size and last-used time.

10. **SPEC-3.10.11**: **Management.** The Status page's Management part lists each directory with its size, last-used time and whether a
    run for that repo is in flight. `GET /status` itself never walks these directories; the table renders a loading
    state on first paint and the actual rows are pushed to a connected viewer once computed, over `/sse/status/storage`
    (SPEC-4.3.32 through SPEC-4.3.37). Each row has a Delete button, and a Delete all button covers every row; both ask for confirmation naming
    the directory and its size. A delete is a `POST` (`/status/cargo-cache/{repo-slug}/delete` and
    `/status/cargo-cache/delete`, mirrored under `/api` as the UI's own buttons use it, 4.2). While a run for the repo
    is in flight the delete is refused with `409` and the page shows the refusal where the person clicked. Each delete
    is logged at `info` with the repo, path and bytes reclaimed; an I/O failure is logged at `error` and shown on the
    page, never as an empty table. The controls need the same authentication as the other Status page controls and add
    no route to the unix socket.

### 3.11 Sidecar Docker storage

- **SPEC-3.11.1**: The Docker-in-Docker sidecar keeps its images, containers, build cache and named volumes in the `/var/lib/docker`
  volume (9). Only unreferenced named volumes were bounded before this requirement.

1. **SPEC-3.11.2**: **Measure.** The runner reads the sidecar's usage by category (images, containers, local volumes, build cache)
   through the Docker CLI against the sidecar daemon (`tcp://127.0.0.1:2375`). A failed read is logged at `error` and
   shown as "unknown", never as zero.

2. **SPEC-3.11.3**: **Ceiling.** The setting `docker_gc.max_bytes` (default 250 GB; assume this value and revise if measurement shows
   otherwise) bounds the total. When it is exceeded on the Docker GC tick and no run is in flight, the runner reclaims
   in this order and stops once under the ceiling: stopped containers older than 1 day, dangling images, build cache
   older than 7 days, unused images older than 7 days, then unreferenced named volumes older than
   `volume_retention_days` (3.8). A pass with a run in flight is skipped and logged.

3. **SPEC-3.11.4**: **Logging.** Each step logs the category, bytes reclaimed, and the size before and after. A failed step logs at
   `error` and the pass continues with the next step; a failed pass is never reported as clean.

4. **SPEC-3.11.5**: **Management.** The Status page's Management part (SPEC-3.10.11) has one row per category with its size and a Prune
   button. This table is also one of the two pushed, not rendered on `GET /status` itself (SPEC-3.10.11, SPEC-4.3.32 through SPEC-4.3.37): a
   loading state renders first and the rows arrive over `/sse/status/storage` once the usage read completes. A prune
   is a `POST` (`/status/docker/{category}/prune`, mirrored under `/api` as the UI's own buttons use it, 4.2), refused
   with `409` while any run is in flight because any run may be using the sidecar, and shown where the person clicked.
   It logs bytes reclaimed at `info`; a failure is logged at `error` and shown. It needs the same authentication as the
   other Status controls and adds no route to the unix socket.

5. **SPEC-3.11.6**: **Scope.** The runner never removes an image, container or volume that a running container references, never uses a
   prune command that needs a force flag to skip its confirmation (removal is by explicit id from a listing), and never
   touches the app's own `/data`, `/config` or `/state` volumes.

### 3.12 Work lifecycle: no unknown state

- **SPEC-3.12.1**: Every unit of work (a tracker issue, a CI-failure remediation, a `/claude` comment run) is in exactly one state that a
  person can read without opening claude-run. The state is the tracker's `AI Agent` field (or, for a `/claude` run, the
  latest run-status comment on the PR). The closed set is: `Queued`, `Working`, `Code Review`, `Needs Review`, `Done`,
  `Failed`. `Working` is the only in-between state, and it is the only state whose truth lives inside claude-run.

1. **SPEC-3.12.2**: **`Working` is backed by a live run.** The field reads `Working` if and only if a `run_inflight_jobs` row exists for
   the issue in a daemon that is running, OR the field was set to `Working` recently enough that a run started by a
   DIFFERENT runner instance polling the same tracker query may still legitimately own it (item 2). The runner never
   leaves `Working` behind on any exit path, including a crash, a restart, a kill, a timeout and a cancel. With
   peered instances (`SPEC-3.17.1` through `SPEC-3.17.22`) the row may also be in a peer's daemon (`SPEC-3.17.7`).

2. **SPEC-3.12.3**: **Reconcile sweep.** On daemon start and every 300 seconds (the automerge reconciler interval), the runner lists
   issues whose field reads `Working` and which have no in-flight row. `run_inflight_jobs` only knows runs of the
   daemon doing the sweep, so before correcting such an issue the sweep also reads the tracker history
   (`IssueTracker::field_changed_at`) for the most recent change to `Working`; a change newer than the action's
   `claude_timeout_seconds` plus a 600 second grace is left alone, since a run of another instance may still own it,
   and the decision is logged at `info` naming the issue key. Past that window, the issue is moved to `Needs Review`
   (or `Queued` below the attempt cap, as in 3.3) with a comment naming the cause and the last recorded step
   (`SPEC-3.14.1` through `SPEC-3.14.9`). Each correction is logged at `warn` naming the issue key. A sweep that cannot read the tracker, or
   whose history read fails, is logged at `error` and retried, never treated as "nothing stuck". The startup-only
   path (`run_inflight_jobs` rows left behind by a dead process of THIS daemon) is unaffected by the window: it
   releases its own issues immediately. With peered instances (`SPEC-3.17.1` through `SPEC-3.17.22`), the sweep also leaves an issue alone
   when a reachable peer's snapshot lists it in flight, per `SPEC-3.17.7`. The sweep is NOT unconditional:
   `concurrency.stuck_working_sweep` (default `true`, DB-backed, live-applied with no restart) can turn
   it off entirely for a multi-instance, non-clustered deployment, where the safeguards above are best-effort and do
   not cover every case (an operator in that topology disables the sweep so this instance never re-queues another
   instance's live run). `false` skips the tracker read and write on every tick: no listing, no correction, no
   comment. A transition to disabled is logged at `warn`, naming the setting; a transition back to enabled is logged
   at `info`. The startup-only path (item above) is unaffected: it only reads rows this daemon's own dead process
   left behind, which no other instance can own.

3. **SPEC-3.12.4**: **Every finalize path ends in a closed outcome.** The table is exhaustive; a path not in it is a defect, and the
   code matches it with no wildcard arm.

   | Path                                                                                              | Resulting field                                                              | Required comment content                                                                                                   |
   | ------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
   | success, verification gate and review pass                                                        | `Code Review`                                                                | PR link, step list                                                                                                         |
   | success, gate failed                                                                              | `Failed`                                                                     | gate command, link to the stored output file (not posted), the base-branch statement (`SPEC-3.3.20` through `SPEC-3.3.25`) |
   | review fail marker                                                                                | `Queued` below the attempt cap, else `Needs Review`                          | findings                                                                                                                   |
   | review fail marker, audit action, follow-up issue filed                                           | `Code Review`, PR promoted                                                   | findings, follow-up key                                                                                                    |
   | review fail marker, audit action, follow-up not filed                                             | `Needs Review`                                                               | findings, the filing failure                                                                                               |
   | review gave no verdict (the review session modified the workdir, timed out, or printed no marker) | one fresh review session is run; if it also gives no verdict, `Needs Review` | both causes                                                                                                                |
   | push rejected, remote diverged                                                                    | one conflict-resolution pass (item 4); on failure `Needs Review`             | conflicting files, both SHAs                                                                                               |
   | push or PR create failed, other cause, not a repeat (item 10)                                     | `Queued` below the attempt cap, else `Failed`                                | redacted git error                                                                                                         |
   | push or PR create failed, and the previous attempt failed the same way (item 10)                  | `Needs Review`                                                               | the repeated cause, both attempt numbers, and the one action a person must take                                            |
   | timeout or cancel with commits                                                                    | `Needs Review`                                                               | limit, last step, PR link                                                                                                  |
   | timeout or cancel without commits                                                                 | `Queued` below the attempt cap, else `Failed`                                | limit, last step                                                                                                           |
   | CI remediation ceiling reached                                                                    | `Needs Review` with `Needs-Info`                                             | run links, failure categories                                                                                              |
   | marker `.claude-run-needs-review`                                                                 | `Needs Review` with `Needs-Info`                                             | the decision needed                                                                                                        |
   | marker `.claude-run-no-code-change`                                                               | done label                                                                   | marker text                                                                                                                |
   | split-only attempt (item 7), two or more fitting pieces                                           | done label; each piece `Queued`                                              | the piece keys                                                                                                             |
   | split-only attempt (item 7), under two pieces or a piece over the timeout                         | `Needs Review` with `Needs-Info`                                             | the cause                                                                                                                  |
   | hard failure                                                                                      | `Failed`                                                                     | cause                                                                                                                      |

   Every `Failed` row whose issue has a recorded PR sets that PR row's `failed` flag, which blocks automerge
   (`SPEC-3.3.8` through `SPEC-3.3.19`). The review session of an attempt runs only after the verification gate passed (`SPEC-3.3.20` through `SPEC-3.3.25`); the
   rows that name a review outcome are reached only on that path.

4. **SPEC-3.12.5**: **Conflict resolution.** When the final push finds a diverged remote branch (`SPEC-3.3.8` through `SPEC-3.3.19`) and the merge conflicts,
   the runner does not stop at an aborted merge. It dispatches one bounded `claude` pass in the same clone that merges
   the remote branch and the base branch, resolves the conflicts, runs the verification gate (`SPEC-3.3.20` through `SPEC-3.3.25`), and pushes
   without a force flag. The pass records a `conflict_resolution` step (`SPEC-3.14.1` through `SPEC-3.14.9`). A second divergence, or a failed
   pass, ends in `Needs Review` per the table. The abort-only behavior is a defect.

5. **SPEC-3.12.6**: **A draft PR is never a state.** A draft PR opened at a checkpoint or a timeout salvage (`SPEC-3.3.1` through `SPEC-3.3.26`) always has an
   issue in a state from the table. A salvaged PR whose later run finishes the work is promoted by the same rules as
   any other PR; the automerge block on a salvaged PR lasts only until a run finishes the work.

6. **SPEC-3.12.7**: **`Needs Review` names one action.** Its comment states the single decision or action a person must take, and the
   issue carries the `Needs-Info` tag only when that action is a decision.

7. **SPEC-3.12.8**: **Estimate against limit.** At pickup, if the issue's `Estimation` exceeds the action's session timeout, the runner
   works it as a split-only attempt instead of refusing it, and coding on the issue never starts. The attempt is
   counted like any other (`limits.max_attempts_per_key` binds a repeated split), clones the repo, runs `claude` with
   the built-in split prompt, and produces no commit and no PR. The prompt requires at least two PR-sized issues, each
   with a full spec and an `Estimation` that fits the timeout, filed in `native.youtrack.write_projects` and linked
   `subtask of` the oversized issue (the one place the no-subtask rule is lifted: the oversized issue becomes the
   grouping parent of its pieces), and still forbids setting `AI Agent` from inside the session. After the run exits
   the runner, through the run's audited tracker, takes the oversized issue's children that did not exist before the
   attempt as the pieces. With two or more pieces, all fitting the timeout, it sets the issue's `Type` to `Story`,
   sets `AI Agent` to `Queued` on each piece, and moves the issue to the no-code state with a comment listing the
   pieces. With fewer than two pieces, or any piece over the timeout or without an `Estimation`, nothing is queued and
   the issue ends in `Needs Review` with `Needs-Info` and a comment naming the cause (item 6). A runner write that
   fails is logged at `error` naming the issue and is never read as a completed split. An issue with no `Estimation`
   is picked up as before.

8. **SPEC-3.12.9**: **CI failures are classified before they spend an attempt.** A CI failure whose log shows a job killed by its own
   `timeout-minutes`, a container that never started, a runner API deadline (`context deadline exceeded`), or no parsed
   test ids with no compiler diagnostic, is an infrastructure failure (`SPEC-3.5.8` through `SPEC-3.5.13`). It does not count toward
   `webhook.agent_pr_fix_attempts`, starts no remediation run, and is shown on the dashboard (`SPEC-4.3.57` through `SPEC-4.3.61`) and in
   the Reports failure-cause series (`SPEC-4.3.48` through `SPEC-4.3.56`) with its category.

9. **SPEC-3.12.10**: **A review session that changes the workdir** has its changes discarded and is re-run once (item 3); the discard is
   logged at `warn` with the changed paths.

10. **SPEC-3.12.11**: **A repeated finalize failure parks instead of re-queuing.** A finalize failure is repeated only when the
    previous attempt of the same issue ended in the same finalize failure path, with an equal redacted cause text, and
    the branch tip is the same commit. Any difference in the path, the cause text or the tip commit makes the failure
    not a repeat. A repeated failure does not spend another attempt, because re-running the agent against an unchanged
    tip with the same refusal has not changed the outcome. The runner records the failure path, the redacted cause text
    and the tip SHA with each attempt (SPEC-3.14.1 through SPEC-3.14.9). The `Needs Review` comment states that the
    previous attempt failed the same way on the same tip commit, and `Needs-Info` is added only when the action is a
    decision (item 6).

### 3.13 Work-start notice and comment provenance

- **SPEC-3.13.1**: Every action that starts work posts a start comment before it clones, as the first runner write for that attempt:
  the `youtrack` action on the issue, the comment-command webhook (`SPEC-3.6.1` through `SPEC-3.6.7`) on the PR or issue that carried the
  comment, the CI-failure remediation on the failure's issue and PR. No action kind is exempt.

- **SPEC-3.13.2**: The start comment names: the action, the attempt number and its stage (`SPEC-3.14.1` through `SPEC-3.14.9`), the run link, the session
  timeout, and an expected duration. The expected duration is the median of the last 20 completed attempts of the same
  action and stage that finished within the last 7 days; with fewer than 3 such attempts it says "no history" instead
  of a number.

- **SPEC-3.13.3**: A comment-command start comment mentions the commenter by login and names the trigger (`/claude`) and the instruction
  length, so the person who typed it sees that it was picked up. Rejections (a missing permission, an over-long body, a
  daily cap) are also posted as comments naming the reason, never only logged.

- **SPEC-3.13.4**: Every runner-posted comment, in addition to the `SPEC-3.9.1` footer, carries a `Source:` line (the action name) and,
  when its run has a known trigger, a `Trigger:` line right after it. The trigger is one of `Scheduled`
  (the scheduler's periodic tick), `WebhookEvent` (with a readable origin such as `CI failure run #42`), `UserCommand`
  (a `/claude` command, with the asker's login), `Manual` (an operator-initiated `trigger` or `run`) and
  `AiAgentPickup` (the `youtrack` action picking up an issue whose `AI Agent` field is `Queued`). The set is closed. A
  comment with no known trigger omits the line.

- **SPEC-3.13.5**: A start comment that fails to post is logged at `error` with the issue key and the cause; the run proceeds, and the
  first progress comment (`SPEC-3.15.1` through `SPEC-3.15.8`) states that the start notice is missing. The failure is never silent.

### 3.14 Step timing

- **SPEC-3.14.1**: Every attempt is a sequence of steps, each timed. Steps are stored in `attempt_steps` (`SPEC-5.2.1`) with `run_id`,
  `job_key`, `attempt`, `seq`, `stage`, `kind`, `label`, `started_at`, `ended_at`, `ok` and `detail`. An attempt is
  never summarized by one duration.

1. **SPEC-3.14.2**: **Stage** is one of: `initial`, `retry-2`, `retry-3`, `ci-remediation`, `conflict-resolution`, `review`, `final`.
   An attempt belongs to one stage; the stage is stored on the attempt and on each step.

2. **SPEC-3.14.3**: **Kind** is a closed set: `clone`, `hook_install`, `postgres_start`, `postgres_healthy`, `coding`, `check`,
   `build`, `checkpoint`, `push`, `pr_create`, `review`, `ci_wait`, `conflict_resolution`, `gate`, `other`.

3. **SPEC-3.14.4**: **Runner-owned steps** (`clone`, `hook_install`, `postgres_start`, `postgres_healthy`, `checkpoint`, `push`,
   `pr_create`, `gate`, `review`, `ci_wait`, `conflict_resolution`) are timed directly by the runner around the call.
   `postgres_start` runs from the container create call to its return, and `postgres_healthy` from there to the first
   successful health probe; a probe that never succeeds is recorded with `ok = false` and the probe's last error.
   The `test-postgres` process (`SPEC-6.6.1`) times these two itself and appends them to the file named by
   `CLAUDE_RUN_STEP_SPANS_FILE`, which the runner sets on every `claude` invocation; the runner reads that file after
   the invocation and stores the rows, carved out of the derived steps. `hook_install` is recorded only when
   the install-hooks command ran. `conflict_resolution` is the `claude` pass of the bounded final-push conflict resolution
   (`SPEC-3.12.5`), and `ci_wait` is the one bounded CI status read `finalize` makes (`SPEC-3.3.8` through `SPEC-3.3.19`); a
   `ci_wait` lists as `CI remediation N` (`SPEC-3.15.1` through `SPEC-3.15.8`) only in the `ci-remediation` stage.

4. **SPEC-3.14.5**: **Agent-run steps** (`coding`, `check`) are derived from the stream log (`SPEC-3.2.1` through `SPEC-3.2.13`): a Bash tool call
   whose command begins with the action's check command (`SPEC-3.3.33`) is a `check`, with `label` `check`; the time
   between steps is `coding`. Classification uses the command text only and is unit tested against recorded logs.
   A command that matches no rule is `other`, never silently `coding`, and no command is classified by recipe name
   or tool name, so none is a `build`. With no check command configured, no step is a `check`.

5. **SPEC-3.14.6**: **Check breakdown.** A `check` step carries sub-steps for each stage the check command prints as a timed
   boundary (for example `fmt`, `clippy`, `build`, `test`), each a row with `kind = check` and `label` set to the
   stage. When the check command prints no boundary, the check is one row and the report says its sub-steps are unknown.

6. **SPEC-3.14.7**: **No gaps.** The sum of an attempt's steps plus the explicit `unaccounted` remainder equals its wall time, and the
   remainder is stored, not dropped. A step that ends by kill or timeout is closed with `ok = false` at the kill time.

7. **SPEC-3.14.8**: **Failed first tries are countable.** Each attempt records `outcome` (the `SPEC-3.12.1` through `SPEC-3.12.10` table row), so the number of
   issues that succeeded on the first, second or third attempt, that ended in `Needs Review` or `Failed`, and that never
   finished (no terminal outcome 300 seconds after their last step) is a query, not an
   estimate.

8. **SPEC-3.14.9**: A step that cannot be recorded (a database write failure) is logged at `error` with the issue key, the step and
   the cause. The attempt continues and its report row is marked "step data incomplete".

9. **SPEC-3.14.10**: A `review` step stores its verdict in `detail` as exactly one of `pass`, `fail` or `no_verdict`, and its `ok` is true
   only for `pass`. The progress table (SPEC-3.15.1 through SPEC-3.15.8) renders the row label from that stored value,
   not from `ok` alone.

### 3.15 Progress comment

- **SPEC-3.15.1**: Every runner-posted lifecycle comment on an issue or PR (the start notice, checkpoint push comments `SPEC-8.8.1` through `SPEC-8.8.2`, check
  results, CI remediation, review verdict, final outcome) carries the same step table, so a reader sees where the work
  is on any comment.

1. **SPEC-3.15.2**: The table has the header row `| # | Step | Type | Step time | Other time before | Total |` and a separator row.
   `Step time` is the step's own duration, `Total` is the elapsed time since the first step; both are `m:ss`, or
   `h:mm:ss` from one hour. `Other time before` is the time between the previous listed step's end and this step's
   start, taken from the stored rows the table's milestones otherwise skip, broken down by kind and ordered largest
   first, for example `coding 3:10, build 1:20, clone 0:15`; it is empty when there is none. Kinds are `coding`,
   `build`, `clone`, `hook_install`, `postgres_start`, `postgres_healthy`, `other` and the stored `unaccounted`
   remainder (`SPEC-3.14.1` through `SPEC-3.14.9` items 4 and 6), so nothing is left unattributed; a span of real elapsed time that has no
   stored row to explain it (for example the gap before a `Retry N` row) folds into `other`. `Step time` plus the sum
   of `Other time before` always equals the difference of `Total` from the previous row. A step not yet reached has
   empty cells.

2. **SPEC-3.15.3**: `Type` is empty for a non-check row. For a `Checks N` row it is the check type(s) of the folded rows: the `label`
   of the parent `check` or `gate` row (`check`, or the gate command).
   A check command's per-stage sub-step rows (`fmt`, `clippy`, ...) do not add their own type. When one `Checks N` folds
   rows of more than one type, the distinct types are joined with `, ` in order. A one-line legend under the table
   states what the types mean: `check` is the configured check command run by the agent, and a gate command is run by
   the runner.

3. **SPEC-3.15.4**: The row the current comment reports is marked `<-- This comment` in every time cell. Earlier rows show their
   times, later rows are listed with empty cells, so the table shows the whole expected path. The comment never edits
   an earlier comment; later comments carry the later row numbers.

4. **SPEC-3.15.5**: The happy path is:

   ```text
   | # | Step | Type | Step time | Other time before | Total |
   | --- | --- | --- | --- | --- | --- |
   | 1 | Initial commit |  | 0:01 | clone 0:01 | 0:02 |
   | 2 | Checkpoint 1 |  | 1:26 |  | 1:28 |
   | 3 | Checks 1 | check | 15:52 |  | 17:20 |
   | 4 | Checkpoint 2 |  | <-- This comment | <-- This comment | <-- This comment |
   | 5 | Checks 2 |  |  |  |  |
   | 6 | Final commit |  |  |  |  |
   | 7 | Checks 3 | ./ci.sh |  |  |  |
   | 8 | Verdict |  |  |  |  |
   | 9 | PR ready |  |  |  |  |
   ```

   The runner's gate (`SPEC-3.3.20` through `SPEC-3.3.25`) is the `Checks 3` row, after the final commit and before the verdict; a failed gate
   ends the table at `Checks 3 (failed)` and then `Failed`, with no `Verdict` row.

5. **SPEC-3.15.6**: An unhappy path inserts its steps where they happen and numbers them in order: `Checks 1 (failed)`, `Retry 2`,
   `CI remediation 1`, `Conflict resolution`, `Review (fail)`, `Review (no verdict)`, `Failed`. `Review (fail)` is a review
   that wrote the fail marker. `Review (no verdict)` is a review that wrote no marker (it modified the workdir, timed
   out, or printed none). A review that passed is `Verdict`. The table for a run that ended in `Needs Review` or
   `Failed` ends with that row, marked `<-- This comment`.

6. **SPEC-3.15.7**: The table is rendered from `attempt_steps` (`SPEC-3.14.1` through `SPEC-3.14.9`), not from comment text, so it survives a restart and a
   resumed run (a resumed run continues the numbering of the branch's earlier attempts).

7. **SPEC-3.15.8**: The table is ASCII only. A row with no recorded time because its data is incomplete shows `?:??` in every time
   cell, not `0:00`.

### 3.16 Comment brevity: verdict and failure

- **SPEC-3.16.1**: A runner comment states the outcome and the one thing a reader needs next. Evidence stays in the run record and is
  linked, never pasted.

1. **SPEC-3.16.2**: **Verdict comment.** The post-success review's comment is at most 5 bullets. The first bullet is the verdict
   (`Review: PASS` or `Review: FAIL`). Each following bullet is one finding as `file:line - what is wrong`, or, on a
   pass, one criterion met. The last bullet links the full evidence on the run page. It contains no headings, no tables
   and no restated invariant or search pattern.

2. **SPEC-3.16.3**: **Evidence file.** The review session writes its working (the invariant, the search pattern and the classified
   hits of the sweep) to a separate evidence file in the scratch directory, not the workdir. The runner stores that
   file with the attempt's stream log and serves it on the run page (`SPEC-4.3.32` through `SPEC-4.3.37`). The review prompt requires the
   sweep to be done in full; only its posting is capped. The pass and fail marker files hold the verdict bullets
   alone. Since the session is granted no `Edit` or `Write` tool, the prompt tells it to write the evidence file and
   the marker through a quoted Bash heredoc instead, and names those three paths as the only files it may create.
   When the session instead reaches for a denied tool and ends with no verdict, the recorded cause names every tool
   call the result event reports as denied (its tool name and target), rather than only stating that no marker was
   written.

3. **SPEC-3.16.4**: **Failure comment.** A `FAILED` comment is at most 3 bullets: the cause first, then what was or was not pushed, then
   the run link. The cause is one line from a closed set: `timed out` (with the limit and turn count), `push rejected`
   (with the one-line git error), `<command> failed` (the gate or hook command), `cancelled`, `agent error` (with its
   one-line message). For a failed verification gate the cause line ends with the base-branch statement
   (`SPEC-3.3.20` through `SPEC-3.3.25`) and the stored-output link, kept on that one line. The raw stream-log path is not in the comment,
   since the run link reaches it.

4. **SPEC-3.16.5**: **Over the cap.** A marker file over its bullet cap is posted truncated to the cap with a final bullet stating how
   many bullets were dropped and linking the full text; the over-length is logged at `warn` with the issue key.
   Truncation is never silent.

5. **SPEC-3.16.6**: **Scope.** The cap applies to the verdict, the failure comment and the `Needs Review` comment (`SPEC-3.12.1` through `SPEC-3.12.10`). Push
   comments (`SPEC-8.8.1` through `SPEC-8.8.2`) keep their commit list.

6. **SPEC-3.16.7**: **Embedded command output.** When a runner-posted comment or PR text embeds a captured command's
   output or error text (`append_stdout_tail`, `git_error`, or a forge CLI failure's stderr tail), that text is
   wrapped in a Markdown fenced code block (triple backticks, or more backticks when the text itself contains a run
   of three or more, so the text can never close the fence early), and it has every terminal escape sequence (ANSI
   colour/cursor codes) and control character other than newline and tab stripped first, since neither renders as
   Markdown text. The SPEC-3.3.20 through SPEC-3.3.25 verification gate's own output never reaches a
   comment at all; the comment names the failed command and links the stored output file (`SPEC-4.3.32` through `SPEC-4.3.37`), or, if
   storing it failed, names that failure instead of a broken link.

### 3.17 Peered instances

- **SPEC-3.17.1**: Two or more claude-run instances, typically at different sites joined by an overlay network and each possibly offline,
  may be peered. Peering is optional and best-effort. Each instance keeps its own state store and keeps working alone; a
  peer is never a dependency of a run. Duplicate work while peers cannot reach each other is accepted, exactly as it is
  without peering. The peer layer only narrows that window and merges what the instances report. Duplicate work while a
  peer is `reachable` and reports owning the work is a defect (`SPEC-3.17.19`).

1. **SPEC-3.17.2**: **Autonomy.** No run, finalize, push, sweep or webhook response waits on a peer beyond the bounded timeouts below.
   With `peers.enabled` false (the default) or no peer configured, behavior is exactly as without this section: no
   route mounted, no outbound call, no row written to `peer_claims`, `peer_cursors` or `peer_work_events`. This instance's own
   `run_summaries` rows are always written, so history is complete when peering is first enabled. No state store is shared between instances.

2. **SPEC-3.17.3**: **Identity.** Each instance generates a UUID `instance_id` on first start and stores it under the `settings` key
   `instance.id`; it is never regenerated. `peers.instance_name` is required when peering is enabled and is unique among
   the peers. A peer that reports this instance's own `instance_id` (a peer URL that points back at itself) is refused
   and logged at `error`. A run is identified across instances by a `run_uuid`, never by its local integer id.

3. **SPEC-3.17.4**: **Configuration.** The DB-backed section `peers` (`config.peers`, `SPEC-6.3.1` through `SPEC-6.3.2`): `enabled` (false), `instance_name`,
   `peers` (a list of `name`, `url`, `token_ref`; `token_ref` names the secret holding that peer's bearer credential,
   either the calling instance's own `auth_token_ref` or, more commonly, a key generated on the CALLED instance's
   Secrets page (`SPEC-4.3.20` through `SPEC-4.3.24`) and pasted here, 7.6),
   `poll_secs` (30, at least 5), `stale_after_secs` (120, at least twice `poll_secs`), `claim_timeout_secs` (5, between
   1 and 30) and `summary_batch` (500). A save with a duplicate peer name, a peer named `all` or `local` (values of the Reports `instance` filter), an unparseable URL or an out-of-range value
   is rejected whole. The topology is a full mesh: every instance lists every other, and no instance relays another's
   data.

4. **SPEC-3.17.5**: **Peer API.** Served only on the TCP listener under `/api/peer`, never on the unix socket (7.14), mounted only when
   enabled, and requiring the bearer credential of 7.6 (the legacy `auth_token_ref` token or a generated API key, SPEC-4.3.20 through SPEC-4.3.24)
   even on a loopback bind. It is read-only except the claim and notify calls,
   which change only the receiver's own peer view, and never starts, cancels or pauses a run or writes a setting. No response carries a secret, a prompt, log text or a
   comment body.
   - `GET /api/peer/state`: `instance_id`, `instance_name`, version, the server's current time, `load` (the count of
     in-flight jobs) and `in_flight` (action, job key and run start for each `run_inflight_jobs` row, and the fields of
     `SPEC-3.17.20`).
   - `GET /api/peer/work?key=<issue key>`: the work query of `SPEC-3.17.14`.
   - `POST /api/peer/notify`: a lifecycle notice (`SPEC-3.17.21`).
   - `POST /api/peer/claim`: body `event_key`, `claimant_id`, `claimant_load`; response `granted` plus the holder's id
     and load (item 7).
   - `GET /api/peer/summaries?after=<seq>&limit=<n>`: this instance's own `run_summaries` rows with `seq` above `after`,
     ascending, at most `min(n, summary_batch)`, with a `next` cursor and a `more` flag (item 9).

5. **SPEC-3.17.6**: **Liveness.** Every `poll_secs` each instance pulls `/api/peer/state` from every peer. A peer is `reachable` if a
   pull succeeded within `stale_after_secs` and `unknown` otherwise. A peer is never called dead, since a partition and
   a crash look the same from here. A change of state is logged (`warn` to `unknown`, `info` to `reachable`) naming the
   peer and the last error. A `401` or `403` from a peer is logged at `error` once per transition, naming the peer and a
   token mismatch, because it is a configuration fault rather than an outage. The last error and last success time are
   kept per peer and shown on the Status page (item 11). A peer whose reported time differs from the local clock by more
   than 60 seconds is logged at `warn`; no decision compares two instances' clocks.

6. **SPEC-3.17.7**: **Sweep.** The stuck-`Working` sweep (`SPEC-3.12.3`) leaves a `Working` issue alone if any of these holds: a
   local `run_inflight_jobs` row exists for it; a reachable peer's latest snapshot, no older than `stale_after_secs`,
   lists it in flight; or its last change to `Working` is within the action's session timeout plus 600 seconds. The
   last condition applies whatever the peers' state, since `unknown` is not `dead`. Only an issue failing all three is
   corrected. A failed read of the issue history leaves the issue alone and is logged at `error` naming the key.

7. **SPEC-3.17.8**: **Event claims.** Applied in the webhook pipeline after the pause and login gates and before dispatch (`SPEC-4.4.1` through `SPEC-4.4.46`
   point 8). A paused instance accepts and drops without claiming, so a peer that also received the event can take it.
   - The `event_key` is `<provider>:<repo>:<event>:<identity>`, built from payload fields identical across every hook
     target: for an action-run delivery the run index and outcome, for a pull-request delivery the PR number, action
     and head commit, for a comment delivery the comment id. It never uses the delivery id, which differs per target. A
     delivery whose identity cannot be built is processed without a claim and logged at `warn` naming the event type.
   - The receiver inserts a `peer_claims` row (`event_key` primary key, `holder_id`, `holder_load`, `claimed_at`),
     `holder_load` being its in-flight job count. If the row already exists, it drops the delivery with `200` and an
     `info` log naming the holder. Otherwise it sends the claim to every `reachable` peer, each bounded by
     `claim_timeout_secs`.
   - A peer with no row for the key records the claimant as holder and grants, unless its own claim step is mid-flight
     for the same key with no row written yet, in which case it compares pairs as below instead of granting outright.
     A peer holding its own row for the key compares `(holder_load, holder_id)` pairs, lower wins: if the claimant's
     pair is lower and the peer has not started
     the event, it records the claimant as holder, drops its own delivery and grants; otherwise (a higher pair, or an
     event it already started) it refuses and names its pair. A grant is final: a row naming a peer is never taken
     back. A peer whose row names a third party refuses. Both sides compare the same two fixed pairs, so simultaneous deliveries yield exactly
     one holder.
   - Any refusal drops the delivery with `200` and an `info` log naming the holder; a lost claim is never retried. All
     grants, or no `reachable` peer, proceed to dispatch.
   - A peer that times out, errors or returns an undecodable reply is bypassed: the receiver proceeds, logs at `warn`
     naming the peer, the `event_key` and the error, and counts the bypass for the Status page. It is never retried.
   - An instance claims only events delivered to it and never forwards an event to a peer. Load therefore decides
     between instances that both received the event, not which instance receives it.
   - `peer_claims` rows are pruned after 24 hours (`SPEC-3.8.14` through `SPEC-3.8.16`).

8. **SPEC-3.17.9**: **Duplicates are accepted.** When a claim is bypassed, both instances may process the event. The dedupe of
   `SPEC-3.5.14` through `SPEC-3.5.18` is per store, so two instances may each open an issue for one failure. No reconciliation is attempted;
   the replicated summaries (item 9) show both runs.

9. **SPEC-3.17.10**: **Summary replication.** Highlights and statistics only. On each job outcome an instance writes a `run_summaries`
   row in the same call that writes `job_outcomes`: `run_uuid` (primary key), `instance_id`, `seq` (monotonic per
   origin), `action_name`, `job_key`, `attempt`, `outcome`, `ok`, `started_at`, `ended_at`, `duration_ms`, `cost_usd`
   and `timed_out`. A row is immutable once written. Every `poll_secs` each instance pulls each peer's rows after the
   `peer_cursors` entry for that peer's `instance_id` and applies a batch and the cursor advance in one transaction,
   inserting by `run_uuid` and ignoring a row already present. A row that fails validation fails the whole batch: it is
   logged at `error` naming the peer and `run_uuid`, the cursor does not advance, and the Status page shows the fault.
   A changed `instance_id` for a configured peer is a new origin and starts at cursor 0. The migration that adds
   `run_summaries` backfills one row per existing `job_outcomes` row, with a fresh `run_uuid` and `seq` in time order,
   so a new peer receives history through the same pull.
   - Not replicated: stream logs, `run_events`, `attempt_steps`, comments, secrets, settings, pause state, attempt
     counters, `daily_ledger`, the CI-failure store and `agent_pull_requests`, which a peer reads by query
     (`SPEC-3.17.14`) and never receives as rows.
   - Spend ceilings (`SPEC-3.2.3`) and `daily_ledger` caps stay per instance. Replicated cost is for reporting only.

10. **SPEC-3.17.11**: **Reports.** With peering enabled, `/reports` and the `GET /report/{summary,daily,weekly,by-weekday,by-hour}`
    series (`SPEC-4.3.41` through `SPEC-4.3.47`) are merged across this instance and every peer's replicated rows by default. The `instance`
    query parameter filters them: omitted or `all` merges, `local` shows this instance only, and a peer's `name` shows
    that peer only. Every instance, this one included, is read from `run_summaries` in this mode, so the merged and
    per-instance figures share one source. The step-time and CI-failure views (`SPEC-4.3.48` through `SPEC-4.3.56`, `SPEC-4.3.57` through `SPEC-4.3.61`) stay per
    instance, and the page says so. A peer that is `unknown`, or whose cursor is behind, is named on the page with its
    last sync time and a note that its figures may lack recent runs. The page never presents a partial total as
    complete.

11. **SPEC-3.17.12**: **Status page.** With peering enabled the Status page (`SPEC-4.3.31`) lists each peer: name, state, last successful
    pull, last error, summary sync state (caught up or behind), the peer's in-flight count when `reachable`, and the
    number of claims bypassed in the last 24 hours. It also lists each peer's in-flight keys with `stage`, `branch` and
    `pr_number`, flags a key in flight on two instances, and shows the number of duplicates logged under
    `SPEC-3.17.19` in the last 24 hours.

12. **SPEC-3.17.13**: **Bounds.** Every call in `SPEC-3.17.14` through `SPEC-3.17.21` goes only to `reachable` peers and is
    bounded by `claim_timeout_secs`. A peer that times out, errors or returns an undecodable reply is bypassed: the
    caller proceeds, logs at `warn` naming the peer, the key and the error, and counts the bypass for the Status page.
    It is never retried.

13. **SPEC-3.17.14**: **Work query.** `GET /api/peer/work` is read-only and requires the credential of `SPEC-3.17.5`. It
    takes either `key=<issue key>`, or `host=<host>&repo=<repo>` with exactly one of `pr=<number>` or `branch=<name>`
    (the PR form); any other combination is `400`. The PR form answers for the issue the answering instance has
    recorded for that PR in `agent_pull_requests`. It returns `instance_id`, `key` (the issue key, null when the PR form
    finds no record), `run` (null, or `run_id`, `stage` and `started_at`), `pr` (null, or `host`, `repo`, `number`,
    `branch`, `state`, `ready`, `salvaged`, `failed` and `fix_attempts`) and `last_outcome` (null, or `outcome` and
    `ended_at`). A key or PR the answering instance has no record of returns `run`, `pr` and `last_outcome` null.
    `run_id` is the answering instance's local id and `stage` is the `SPEC-3.14.2` stage of the attempt. The response
    carries no secret, prompt, log text or comment body.

14. **SPEC-3.17.15**: **Owner.** An instance owns a key while it has a live `run_inflight_jobs` row for it, or else an
    `open` `agent_pull_requests` row for it. It owns a PR (`host`, `repo` and number) while it has an `open`
    `agent_pull_requests` row for that PR. A key reported with a live run by two instances is a duplicate
    (`SPEC-3.17.19`).

15. **SPEC-3.17.16**: **Pickup consults peers.** After the dependency gate and the CI in-flight cap (`SPEC-3.3.3`) and
    before the pickup writes `Working`, the instance sends the work query (`SPEC-3.17.14`) for the key to every
    `reachable` peer. A peer reporting a live run defers the pickup: the issue is left as it is, no attempt is consumed,
    nothing is cloned, and the deferral is logged at `info` naming the peer and its `run_id`. A peer reporting an open
    PR and no live run lets the pickup proceed on that PR's branch with no second PR, and the instance records the PR
    in its own `agent_pull_requests` with the peer's `fix_attempts`.

16. **SPEC-3.17.17**: **Pickup claim.** The pickup then takes a claim by the mechanics of `SPEC-3.17.8`, with `event_key`
    `youtrack:<key>:pickup:<time the Queued value was written>`. A refusal defers the pickup as in `SPEC-3.17.16`, and an
    instance that has already written `Working` for the key refuses.

17. **SPEC-3.17.18**: **Ownership of incoming events.** Before the claim of `SPEC-3.17.8`, an instance that received an
    event naming a PR, and does not own that PR (`SPEC-3.17.15`), sends the work query in its PR form to every
    `reachable` peer. A pull-request delivery names its PR by number, and a comment delivery on a PR by its issue
    number. An Action-run delivery names no PR: the instance matches its `commit_sha` against the `head_sha` of the
    repository's open PRs (`Forge::list_open_prs`). When that read fails or nothing matches, the instance skips this
    step and goes on to the claim, logging a failed read at `warn` naming the repository and the run index. An event
    naming no PR, such as a comment on a plain issue, skips this step. If a peer owns the PR, the instance drops the
    delivery with `200` and an `info` log naming the owner, and takes no claim. The owner handles the event through its
    own hook target. A delivery the owner never received is not handled until the next event.

18. **SPEC-3.17.19**: **A reachable duplicate is a defect.** A run that learns from a snapshot or a work query that a
    peer has a live run for its key logs at `error` naming the key, both runs (each by `instance_id` and `run_id`) and
    the peer, and comments once on the issue. It cancels neither run.

19. **SPEC-3.17.20**: **Live snapshot.** Each `in_flight` entry of `GET /api/peer/state` also carries `run_id` (this
    instance's local id), `stage` (the `SPEC-3.14.2` stage of the attempt), `branch` and `pr_number` (null before a PR
    exists).

20. **SPEC-3.17.21**: **Lifecycle notices.** After an event is durable locally, the instance sends
    `POST /api/peer/notify` to every `reachable` peer: `event` (`pickup_started`, `pr_opened`, `outcome`, `requeued`,
    `ceiling_reached` or `cancelled`), `key`, `instance_id`, `run_id`, `at` and `pr_number` when one exists. The receiver
    stores it in `peer_work_events`, idempotent per `(instance_id, run_id, event)`, and shows it on the Status page. A
    notice starts, cancels or pauses no run and writes no tracker field or setting. The snapshot of `SPEC-3.17.6` stays
    authoritative, so a missed notice is corrected at the next poll.

21. **SPEC-3.17.22**: **Cancel stays local.** `cancel` stops only a run of this instance. A peer's run is shown but not
    cancellable from here, and the Status page names the instance on which it is cancelled.

### 3.18 Notifications

- **SPEC-3.18.1**: The daemon notifies web accounts (`SPEC-7.9.1`) of events that need a person, over two channels:
  desktop and email. The events are the login events of `SPEC-3.18.5` and `SPEC-3.18.6`.

- **SPEC-3.18.2**: Each account sets its own notification preferences on its user preferences page: desktop on or off,
  email on or off, and the email address to send to. Every account, existing or new, starts with desktop on and email
  off.

- **SPEC-3.18.3**: A desktop notification is a browser notification shown while a signed-in claude-run tab is open, once
  per event in each browser. No notification reaches a closed browser. The preferences page shows whether the browser
  has granted, denied or not yet been asked for permission, or cannot show notifications, and lets the user grant it.

- **SPEC-3.18.4**: Email is sent through the SMTP configuration of `SPEC-7.11.3`. A failed send, including an
  unconfigured SMTP environment or an account with email on and no address, is logged at `error` naming the event, the
  account and the cause. It does not stop delivery to other accounts. There is no separate notification test.

- **SPEC-3.18.5**: **Login required.** Every `login_required` trip (`SPEC-3.7.5`), of either source, is one event, and
  the message names the failing credential. No further event is raised for that source, including after a daemon
  restart, until the trip has cleared and the gate trips again.

- **SPEC-3.18.6**: **Login expiring.** When the credential in use is the `login` source and
  `claudeAiOauth.refreshTokenExpiresAt` (`SPEC-7.4.2`) is 24 hours away or less, one event is raised for that expiry
  time, naming it. A later sign-in with a new expiry time is eligible again.

- **SPEC-3.18.7**: A notification names the instance and links to its Settings page when `CLAUDE_RUN_PUBLIC_URL` is set.
  It carries no token, key or other credential value.

## 4. Interfaces

### 4.1 CLI

- **SPEC-4.1.1**: Global flags: `--actions-dir <dir>` (env `CLAUDE_RUN_ACTIONS_DIR`), `--color auto|always|never`.

#### JSON syntax highlighting

- **SPEC-4.1.2**: JSON printed to a terminal (`--color auto`, a TTY) or forced on is syntax-highlighted token by token (keys, strings,
  numbers, `true`/`false`/`null`) with the surrounding structure and whitespace copied through unchanged; stripping the
  color codes back out always yields byte-identical output to the plain `serde_json::to_string_pretty` form, so a
  scripted consumer piping the output (`claude-run status | from json`) is unaffected by color being on or off.

  | Command                                                                                           | Behavior                                                                     |
  | ------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
  | `run <action>`                                                                                    | Run one action once, holding the per-action lock                             |
  | `serve [--detach] [--no-socket]`                                                                  | Start the daemon                                                             |
  | `stop`                                                                                            | SIGTERM the daemon; no-op when not running; never force-kills                |
  | `restart [--no-socket] [--detach]`                                                                | Stop then serve                                                              |
  | `trigger <action>`                                                                                | Ask the daemon to run an action now                                          |
  | `cancel <run_id> [--job <key>]`                                                                   | Cancel an in-flight run, or with `--job` one job of it (needs a daemon)      |
  | `pause [action] [--reason]`, `resume [action]`                                                    | Global or per-action pause                                                   |
  | `status`                                                                                          | Print daemon status JSON                                                     |
  | `action list`, `action show <name>`, `action delete <name>`, `action reset-attempts <name> <key>` | Action management                                                            |
  | `access check [--repo owner/name] [--host] [--project] [--secret]`                                | Read-only credential and access probes; non-zero exit when any probe fails   |
  | `access reset-2fa <username>`                                                                     | Clear TOTP enrollment and recovery codes, rotate the session key (DB-direct) |
  | `secret set <name>`, `secret list`, `secret delete <name>`                                        | Encrypted secrets; `set` reads the value from a hidden prompt or stdin       |
  | `test-postgres [--image] [--init-sql ...] -- <command>`                                           | Run a command against a throwaway Postgres container                         |
  | `mcp stdio`                                                                                       | Read-only troubleshooting MCP server over stdio                              |
  | `migrate [--from]`                                                                                | Import legacy JSON state files into SQLite                                   |
  | `import [--from] [--allow-nonempty]`                                                              | Copy a SQLite store into the configured database                             |

- **SPEC-4.1.3**: Exit codes: 0 ok, 1 paused, 2 locked, 3 config error, 4 daily cap, 5 unexpected, 6 over budget, 7 conflict, 8 login
  required, 130 cancelled.

- **SPEC-4.1.4**: CLI mutations delegate to the daemon over the unix socket when it is reachable (a bare `connect()` to the socket path
  succeeds; this does not confirm the daemon answers HTTP) and otherwise operate on the database. `trigger` and
  `cancel` are the two exceptions: a scheduled pickup or an in-flight run exists only inside the daemon process, so
  with no reachable socket both fail outright rather than falling back to the database. A socket-dependent command
  that finds the socket unreachable but the daemon's pidfile alive and `serve --no-socket`'s marker present (2.2) tells
  the operator to use the TCP web UI / `/api` instead of reporting the daemon as not running. `action list` / `action
  show` rescan the actions directory themselves first when no daemon is reachable (3.1's rescan never happens
  otherwise); `action delete` / `action reset-attempts` apply the same guards (in-flight-run refusal, missing-row 404)
  directly against the database that the daemon's own handlers enforce. `stop`'s own poll grace (5s) is the CLI's
  patience waiting for the daemon to finish its separate 30-second shutdown grace (2.2); timing out reports failure
  without ever sending SIGKILL. `restart` is implemented as stop, then `exec()` into a fresh `serve` invocation (not an
  in-process restart); a stop that times out aborts the restart without execing. `migrate`'s source defaults to
  `~/.local/share/claude-run/state` when `--from` is unset; its target is always the configured database, never
  SQLite-only. `import` refuses a self-import (its resolved source and target are the same store) independent of the
  `--allow-nonempty` guard. `secret set` never accepts an empty value; piped input has exactly one trailing newline
  (`\n` or `\r\n`) stripped, and interactive input is prompted twice with echo disabled and must match.

### 4.2 JSON API

- **SPEC-4.2.1**: Served at the root of the unix socket (unless `--no-socket`) and under `/api` on the TCP listener.

  | Method and path                                                                                                                | Purpose                                                                                                                                                                                   |
  | ------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `GET /status`                                                                                                                  | Version, global pause, activity snapshot, readiness, stale dependency gates, attempt-cap hits, actions                                                                                    |
  | `GET /actions`                                                                                                                 | List actions                                                                                                                                                                              |
  | `POST /actions/{name}/trigger`                                                                                                 | Queue a trigger (400 for synthetic actions, 404 unknown, 409 when paused or not ready, 503 queue full)                                                                                    |
  | `POST /actions/{name}/pause`, `/resume`                                                                                        | Per-action pause                                                                                                                                                                          |
  | `POST /actions/{name}/attempts/{key}/reset`                                                                                    | Clear an attempt counter (404 when none)                                                                                                                                                  |
  | `POST /actions/{name}/delete`                                                                                                  | Delete (403 synthetic, 409 when a run is in flight)                                                                                                                                       |
  | `POST /runs/{id}/cancel`                                                                                                       | Cancel a run                                                                                                                                                                              |
  | `POST /runs/{id}/jobs/{key}/cancel`                                                                                            | Cancel one job of a run (SPEC-3.7.6)                                                                                                                                                      |
  | `POST /pause`, `POST /resume`                                                                                                  | Global pause                                                                                                                                                                              |
  | `GET`/`PUT /settings/{section}`                                                                                                | Settings sections `mint`, `webhook`, `webhook_comment`, `log_filter`, `workdir_gc`, `stream_log_gc`, `preferences`, `concurrency`, `db_retention`, `docker_gc`, `claude`, `auth`, `peers` |
  | `GET /report/summary`, `/report/daily`, `/report/weekly`, `/report/by-weekday`, `/report/by-hour`                              | Aggregations; query `range` (`30d`, `90d`, other values mean all time), `action` and, with peering enabled, `instance` (`all`, `local` or a peer name; `SPEC-3.17.11`)                    |
  | `GET /peer/state`, `POST /peer/claim`, `GET /peer/summaries`                                                                   | Peer API (`SPEC-3.17.5`); TCP listener only, bearer-authenticated, mounted only when peering is enabled                                                                                   |
  | `GET /report/time-by-kind`, `/report/checks`, `/report/stages`, `/report/funnel`, `/report/failure-causes`, `/report/postgres` | Step-time aggregations (`SPEC-4.3.48` through `SPEC-4.3.56`); same `range` and `action`                                                                                                   |
  | `POST /access/check`                                                                                                           | Same typed report as `access check`                                                                                                                                                       |

- **SPEC-4.2.2**: A trigger is refused before it is queued, never accepted and silently dropped: a synthetic action (event-driven, no
  `prompt`/`input`) 400s by name from the one shared predicate the web UI also uses; an unknown name 404s; a global
  pause or a not-ready daemon 409s naming the reason (the pause's own annotation, or the readiness gate's message), so
  the caller is never told a run was queued when the dispatcher would have dropped it; a full trigger queue 503s. Delete
  refuses (409) a name with a run in flight, checked both in the daemon's in-memory dispatch set (a run dispatched
  before its `runs` row exists) and the database (a recorded run with no `ended_at`); otherwise it removes the YAML
  file (tolerating one already gone), the action index row, and derived control state (`paused_actions`,
  `attempt_counters`, `daily_ledger`), keeping run history (`runs`, `job_outcomes`, stream logs) for audit. An
  attempt-counter reset 404s a key with no counter, otherwise clears it and records a `warn`-level `run_events` row
  naming the discarded count, so the mutation is never invisible. A pause reason is read from either `{"reason":...}`
  JSON or the `reason=...` urlencoded body htmx's Pause form posts; an unparseable body is logged at `warn` and the
  pause proceeds with no reason rather than being refused. A settings `PUT` validates the body against the section's
  config struct before persisting anything: a validation failure 400s with the message and nothing is saved; a secret
  field in the response names only its `*_ref`, never its value. `/status`'s `activity` field is the same `Activity`
  snapshot (9) the `status` command and the Status page's quiet indicator read, so the three cannot disagree about
  whether a restart is safe; its `stale_gates` and `attempt_cap_hits` are the dependency-gate (3.3) and per-key
  attempt-cap (3.1) backlogs an operator without the web UI would otherwise have no machine-readable view of.
  `/access/check` is the typed report defined in 4.6.

### 4.3 Web UI (TCP, default port 7321)

- **SPEC-4.3.1**: Pages: `/` dashboard; `/actions/new`, `/actions/new/raw`, `/actions/new/youtrack`, `/actions/new/closed-issue-summary`;
  `/actions/{name}` with `/durations`, `/events` (redirect), `/edit`, `/edit/yaml`, `/export`, `/delete`; `/logs`; `/secrets` with
  rotate, delete and check; `/access`; `/settings` with per-section saves and the Claude, YouTrack, Forgejo, GitHub and git
  auth cards; `/reports`; `/status` and `/status/activity`, with `/about` and `/about/activity` redirecting permanently to
  them; `/status/cargo-cache/{repo-slug}/delete` and `/status/cargo-cache/delete`; `/status/docker/{category}/prune`; `/runs/{id}`; `/runs/{id}/jobs/{key}/attempt/{attempt}`;
  `/sse/runs/{id}/jobs/{key}/attempt/{attempt}` (live stream); `/static/htmx.min.js`, `/static/idiomorph-ext.min.js`,
  `/static/mascot.png`, `/static/favicon.ico`, `/static/apple-touch-icon.png`, `/static/brand-mark.png`. A signed-out
  browser at `/` gets the landing page instead of the dashboard (`SPEC-7.16.1` through `SPEC-7.16.3`).
  Auth routes: `/login`, `/login/2fa`, `/logout`, `/setup`, `/account/2fa/setup`, `/invite/{token}`, `/settings/accounts` with
  invite, remove and revoke; these and their handlers in `src/web_admin.rs` / `src/auth.rs` are specified separately
  (`SPEC-7`), this section's subsections cover only the pages owned by `src/web/mod.rs`, `src/web/native_forms.rs`,
  `src/report.rs` and `src/paint.rs`.

#### Dashboard and run search

- **SPEC-4.3.2**: The dashboard lists every configured action plus the two always-present synthetic rows (`audit-run`,
  `closed-issue-summary` reporting), each annotated with its live pause/readiness/dependency-gate state and its most
  recent run; a synthetic row that resolves disabled hides itself rather than rendering a dead trigger button.

- **SPEC-4.3.3**: Job search matches a free-text needle against job keys and, when given, the matching portion of the job's stream log
  (a short snippet around the first match), filterable by action, trigger source and a recent-run window.

- **SPEC-4.3.4**: The duration and plan-usage charts on the dashboard are built from the same `report::` series the Reports page uses,
  scaled to the widget's own bar/line geometry rather than the page's full chart.

#### Action detail, durations and events

- **SPEC-4.3.5**: `/actions/{name}/events` is a redirect to the dashboard's events view scoped to that action, not a page of its own.

- **SPEC-4.3.6**: The events view's level/action/context filters are populated from the distinct values actually present in
  `run_events`, not a fixed list, so a filter never offers a value with zero matching rows.

- **SPEC-4.3.7**: `/actions/{name}/durations` charts one action's own run-duration history; an action with no runs yet renders the page
  with an empty chart rather than 404ing.

#### Action create, edit, export and delete

- **SPEC-4.3.8**: `/actions/new/raw` and `/actions/{name}/edit/yaml` both validate the submitted YAML with the same `validate_str` path the
  loader uses and re-index the action on a successful save; a rejected save re-renders the editor with the validation
  message instead of discarding the submission.

- **SPEC-4.3.9**: `/actions/{name}/delete` and `/actions/{name}/export` operate on the file indexed for that action name, resolved
  through the action index rather than a path built from the name directly, so a deleted or renamed file on disk cannot
  be reached through a stale name.

- **SPEC-4.3.10**: A synthetic action (`audit-run`, `closed-issue-summary` reporting) rejects edit, export and delete: there is no file
  backing it to touch.

- **SPEC-4.3.11**: The edit page of a `scripted` action with an `env` block offers an Environment form: one field per key,
  posted to `/actions/{name}/env`. Saving rewrites only the changed values in place, leaving comments, key order and
  every other line as they were; the result goes through the same `validate_str` path, and nothing is written unless
  its parsed `env` equals the submitted values. A key not already in the block, or a native action, is refused with
  the editor's validation message. Keys are added or removed in the raw YAML only.

- **SPEC-4.3.12**: `/actions` and `/actions/{name}/env` are POST-only; each also answers `GET` with a `303` redirect (to
  `/actions/new/raw`, or the action's own `/edit` page) rather than `405`, since a rejected submission can leave
  that URL in the address bar.

#### Native action editor forms

- **SPEC-4.3.13**: `GET`/`POST /actions/{name}/edit` is the structured editor of a kind that has one (`youtrack`,
  `closed-issue-summary`), and it is the default way to edit that kind. `GET`/`POST /actions/{name}/edit/yaml` is the
  YAML editor of every kind. A kind with no structured editor (`scripted`) serves the YAML editor at both paths. Each
  editor shows a link to the other. A native action is created through `GET`/`POST /actions/new/{kind}`. There is no
  `/form` route.

- **SPEC-4.3.14**: Every submitted form is serialized to YAML and run through the same `validate_str` + write + re-index path the YAML
  editor uses, so a structured save can never write a file the YAML editor would reject; a rejected save re-renders the
  form inline with the validation message rather than discarding the submission.

- **SPEC-4.3.15**: A structured save overlays every field the form owns onto the existing YAML mapping and leaves
  every other key as it was.

- **SPEC-4.3.16**: A checkbox absent from the submitted body is a false value, never a fallback to the loaded action's or the kind's
  default; a cleared text field whose config key has a documented default is written back as that default rather than
  as an empty string, and a cleared field with no default removes the key instead.

- **SPEC-4.3.17**: The new-action filename is derived from the posted name through `safe_action_stem` (letters, digits, `-`, `_`, `.`
  only); a save is rejected if that file already exists rather than silently overwritten.

- **SPEC-4.3.18**: If the on-disk YAML for an action being edited fails to parse, the save is rejected with a message pointing at the
  YAML editor rather than silently treated as an empty mapping.

- **SPEC-4.3.81**: The structured editor of a kind has a field for every key its schema accepts, at every nesting
  level, including the common keys (`dedup_key`, `concurrency`, `claude`, `limits`, `schedule`) and the whole `privacy`
  block. A test derives the key list from the kind's config struct and fails when any key has no field.

- **SPEC-4.3.82**: Each editor's link to the other submits the current, unsaved state, and nothing is written to disk.
  The structured editor serializes its fields to YAML and renders the YAML editor with that text. The YAML editor
  parses its current text and renders the structured editor with those values. If the text fails schema validation,
  the switch is refused with the validation message and the YAML editor keeps its text.

- **SPEC-4.3.83**: A YAML text that passes `validate_str` but that the structured editor cannot represent is a defect.
  The structured editor renders an error naming the key and the reason and logs it at `error` with the action name. It
  never drops the key or falls back to the YAML editor silently, and the YAML editor stays reachable.

- **SPEC-4.3.84**: A structured editor, for editing or for creating an action, uses the full width of the main region.
  Its cards sit in two columns when each column can be at least 420 pixels wide and stack to one column otherwise. The
  row of form actions (Save, Cancel and the link to the YAML editor) spans both columns. The cards keep their order in
  the document, so keyboard order does not change with the width.

#### Logs page

- **SPEC-4.3.19**: `/logs` renders `run_events` filtered by level, action and context, windowed to a configurable recent period, newest
  first.

#### Secrets page

- **SPEC-4.3.20**: A secret name is restricted to a safe identifier charset; `/secrets` create, rotate and delete all reject a name
  outside that charset before touching the store.

- **SPEC-4.3.21**: Rotating or deleting a secret still in use by an action's `token_ref` or the `auth` settings is allowed; the page
  does not track or block on referential use.

- **SPEC-4.3.22**: The secrets page never renders a stored secret's value, only its name and `last_used_at`; `check` (`SPEC-7.1.1` through `SPEC-7.1.5`)
  reports whether a name resolves, not what it resolves to.

- **SPEC-4.3.23**: An "API Keys" section lists every row of the `api_keys` table (name, created, last used, a Revoke button) and a
  form to generate a new one. Generating mints `crk_` followed by 64 lowercase hex characters (32 bytes from
  `getrandom`), stores only its SHA-256 hash, and renders the plaintext key exactly once, on the response to that
  generate call; it is never shown or recoverable again. Revoke deletes the row outright; there is no soft-revoke
  state. These keys authenticate `/api/peer/*` (`SPEC-3.17.5`, `SPEC-7.6.1` through `SPEC-7.6.6`) only, never the web UI or `/api/*`.

- **SPEC-4.3.24**: `/secrets/api-keys`, `/secrets/api-keys/{name}/revoke`, `/secrets/{name}/rotate`, `/secrets/{name}/delete` and
  `/secrets/{name}/check` are POST-only; each also answers `GET` with a `303` redirect (to `/secrets`, or `/access`
  for `check`) rather than `405`, since a POST response at that URL can leave it in the address bar.

#### Access page

- **SPEC-4.3.25**: `/access` runs the same typed report as `access check` / `POST /api/access/check` (`SPEC-4.2.1` through `SPEC-4.2.2`) and renders it as a
  page instead of JSON.

#### Settings page and service auth cards

- **SPEC-4.3.26**: Each settings section (`SPEC-6.3.1` through `SPEC-6.3.2`) saves independently; saving one section never touches another section's stored
  value, and a save takes effect without a daemon restart.

- **SPEC-4.3.27**: The Claude, YouTrack, Forgejo, GitHub and git auth cards each validate and materialize their own credential
  (`SPEC-7.3.1` through `SPEC-7.3.4`) on save; a YouTrack, Forgejo, GitHub or git card left blank clears that credential's
  configured secret reference rather than leaving a stale reference pointed at a deleted secret. The Claude card's API
  key field is the exception: a blank submission is rejected with an error naming the field, and the stored key is
  removed only by the explicit action in `SPEC-4.3.62`.

- **SPEC-4.3.28**: The email test action (`auth_test_email`) sends a real test message through the configured SMTP settings and
  reports delivery failure inline, without persisting anything.

- **SPEC-4.3.29**: The Claude login card starts, submits a code to, and can cancel, the interactive broker session (`SPEC-7.5.1` through `SPEC-7.5.3`); the
  rendered banner reflects the broker's own session state, not a separate poll of `claude auth status`.

- **SPEC-4.3.30**: Every section save and service-auth card save is POST-only (`/settings/{section}`, `/settings/auth/claude`,
  `/settings/auth/claude/login`, `/settings/auth/claude/code`, `/settings/auth/youtrack`, `/settings/auth/forgejo`,
  `/settings/auth/github`, `/settings/auth/git`, `/settings/auth/email/test`); each also answers `GET` with a `303`
  redirect to `/settings` rather than `405`, since a rejected submission re-renders the full page at that same URL.
  `/settings/auth/claude/cancel` stays POST-only: it always redirects and never renders a page.
  `/settings/auth/claude/remove-key` (`SPEC-4.3.62`) is POST-only on the same terms as the other Claude card routes.

- **SPEC-4.3.62**: While a stored Anthropic API key exists, the Claude auth card shows a remove action for it, and shows none
  otherwise. Posting it deletes the stored secret, clears `anthropic_key_ref`, clears the key held in memory for
  `claude` children and the status probe, and clears a login-required trip whose source is that key (`SPEC-3.7.5`), all
  in the one request and with no restart. It logs one `info` line naming the secret. A step that fails fails the request
  with a message naming the step, and the card never shows the key as removed unless the secret is gone. Posting it with
  no stored key is an error, not a silent no-op.

- **SPEC-4.3.63**: Saving an Anthropic API key first runs a bounded live authentication check with that key (`30s`, with no
  model run), and has three outcomes that are never collapsed: accepted, and the key is stored; rejected as invalid,
  and nothing is stored, the card re-renders with a `4xx` status and the rejection reason from the check; the check
  could not complete (spawn failure, timeout, network), and nothing is stored, the card says the check could not
  complete and why, as a different message from a rejection. A key is never stored unchecked. A save that stores a key
  clears a login-required trip whose source is the key (`SPEC-3.7.5`).

#### About and activity pages

- **SPEC-4.3.31**: `/about` and `/about/activity` render the version, build metadata and the same `quiet` restart-safety flag `GET
  /api/status` exposes (`SPEC-9`), plus a recent-activity feed across all actions. With peering enabled the Status page
  also lists each peer (`SPEC-3.17.12`). The Management part's two disk-usage tables (SPEC-3.10.11, SPEC-3.11.5)
  render a loading state on this first paint; their rows are pushed separately once computed (SPEC-4.3.32 through SPEC-4.3.37).

#### Run detail, job stream and live SSE

- **SPEC-4.3.32**: `/runs/{id}` 404s an unknown run id, otherwise lists its jobs sortable by key, outcome, duration and
  cost, each linked through the action's configured `link_template` (falling back to a bare issue-key heuristic when
  none is set) so a job key that looks like a tracker issue becomes a clickable link. While the run is in flight, each
  job of a `youtrack` run that is still in its batch has a Cancel button that cancels that job alone (SPEC-3.7.6).

- **SPEC-4.3.33**: `/runs/{id}/jobs/{key}/attempt/{attempt}` resolves the attempt's on-disk stream-log path and renders it with the
  run's blocker signature, if any, rendered through the same link-template resolution.

- **SPEC-4.3.34**: `/runs/{id}/jobs/{key}/attempt/{attempt}/gate-output` serves the SPEC-3.3.20 through SPEC-3.3.25 verification gate's stored output
  (written only when the gate failed, with its base-branch section when one was stored) as plain text; it 404s an unknown run and an attempt with no stored file alike.
  Unlike the review-evidence route, this path is built from the untrusted `key` segment rather than read back from a
  DB-recorded column, so it canonicalizes the resolved path and checks it resolves under the logs directory before
  reading it, the same symlink-escape defense `get_stream_log` (`SPEC-4.5.1` through `SPEC-4.5.4`) applies to its own DB-recorded path.

- **SPEC-4.3.35**: `/sse/runs/{id}/jobs/{key}/attempt/{attempt}` is a server-sent-events feed over that same on-disk `.jsonl` log: it
  404s an unknown run, waits briefly for the file to appear on a still-running job, reports a permanently absent file
  as `stream-log-gone` on an ended run versus `no-stream-yet` on a live one, resumes from `Last-Event-ID` (or a
  `lastEventId` query parameter on a manual reconnect) by line index, and closes with a `done` event on a `type:
  result` line or a matching `job_outcomes` row.

- **SPEC-4.3.36**: Each SSE line carries a server-formatted `ts_fmt` alongside its raw `ts` (the browser cannot run the daemon's
  strftime), honoring the operator's configured locale/timezone/datetime format (`SPEC-6.3.1` through `SPEC-6.3.2`); a line that is not a JSON
  object, or carries no string `ts`, passes through unchanged.

- **SPEC-4.3.37**: `/sse/status/storage`, mounted on the web router only (never the unix socket), pushes the Status page's two slow
  Management reads (SPEC-3.10.11, SPEC-3.11.5) to a connected viewer. On connect it starts the Cargo cache directory
  walk and the Docker storage usage read independently, each as its own task, and emits one named event per read as it
  finishes (`cargo-cache`, `docker-storage`), each carrying a server-rendered HTML fragment, then a `done` event before
  closing. The two reads are started only by this connection, never by a timer, so an unattended daemon walks neither
  directory for this page. A viewer who navigates away drops the connection, which drops the stream future; no further
  event is produced for that viewer. A failed read (the Cargo directory unreadable, the Docker usage read failing)
  still emits its named event, carrying an error fragment naming the cause instead of an empty table, and logs at
  `error`.

#### Static assets

- **SPEC-4.3.38**: `/static/htmx.min.js` and `/static/idiomorph-ext.min.js` are served from the binary's own embedded copy, not fetched
  from a CDN, with a one-year immutable cache-control header so the browser never re-requests them.

- **SPEC-4.3.39**: `/static/mascot.png`, the landing page's art (`SPEC-7.16.1` through `SPEC-7.16.3`), `/static/favicon.ico` (`image/x-icon`),
  `/static/apple-touch-icon.png` and `/static/brand-mark.png` (`image/png`) are each served the same way from the
  matching `assets/*` file, with a one-day cache instead of immutable, so replacing a file reaches browsers after an
  upgrade. The favicon and apple touch icon are linked from every page head; the brand mark is the small Clarence head
  chip shown before the app name in the header. Unlike the mascot, all three are public in every gate state (`SPEC-7.6.1` through `SPEC-7.6.6`):
  they carry no instance data and are needed on `/login` and `/setup` while signed out.

#### Web error responses

- **SPEC-4.3.40**: Every fallible page handler returns one `WebError` type: a status code plus a plain message, with `From`
  conversions from the error types handlers actually hit (the crate's own error, a database error, a filesystem
  error, a template error), so a stray `?` can never bypass the page's error rendering. To a request that accepts
  `text/html`, a `WebError` renders as an HTML page at its status code: inside the shared layout (`SPEC-4.3.64`) for a
  signed-in browser, inside the signed-out layout otherwise, naming what went wrong in words and linking to the page
  one level up and to the dashboard (or to `/login` when signed out). Any other request, and every path under `/api/`,
  gets the plain-text response at its status code as before. A path that matches no route gets the same HTML `404`
  page, never an empty body.

#### Reports page and aggregation

- **SPEC-4.3.41**: `/reports` and its JSON siblings `GET /report/{summary,daily,weekly,by-weekday,by-hour}` (`SPEC-4.2.1` through `SPEC-4.2.2`) share one
  aggregation layer (`src/report.rs`); the `range` (`30d`, `90d`, other values mean all time) and `action` query
  parameters filter every series identically.

- **SPEC-4.3.42**: `daily_ledger` is already local-dated and is the source for the daily and weekly spend/run-count series;
  `job_outcomes.ts` and `runs.started_at`/`ended_at` are UTC and are converted to the daemon's local timezone before
  weekday/hour bucketing.

- **SPEC-4.3.43**: `by-weekday` and `by-hour` always return a fixed 7- or 24-bucket series (Sunday first, respectively `0..=23`), even
  when a bucket has no data, rather than omitting an empty bucket.

- **SPEC-4.3.44**: The top-line `summary` totals spend and run count from `daily_ledger` and run minutes from `runs` (the only table
  with both a start and an end timestamp; a run with a NULL `ended_at` is excluded from the minutes total).

- **SPEC-4.3.45**: With peering enabled these five series read `run_summaries` instead, merged across instances by default and
  filterable by an `instance` parameter (`SPEC-3.17.11`). A "run" there is one recorded attempt (one summary
  row), dated and bucketed by the local time its attempt ended (starts and minutes by the time it started), and run
  minutes are the attempts' own durations. An `instance` that is not `all`, `local` or a configured peer is a `400`
  (with peering disabled, any peer name is), and a peer not yet reached since the process started is a `409`.

- **SPEC-4.3.46**: The Claude plan-usage chart reads its series oldest first (so the chart draws left to right); the most-recent-
  invocations table is a separate newest-first query capped at 20 rows, not a reverse-and-slice of the chart's rows.

- **SPEC-4.3.47**: The Status page (`/status`, the former About page) carries build and version information, the quiet indicator, the
  global Pause and Resume control, the activity list, and the Management part (SPEC-3.10.11). The nav entry "About" is
  "Status".

#### Reports: where the time goes

- **SPEC-4.3.48**: `/reports` gains the series below, all built from `attempt_steps` and the attempt outcomes (`SPEC-3.14.1` through `SPEC-3.14.9`), filtered by
  the same `range` and `action` parameters as `SPEC-4.3.41` through `SPEC-4.3.47`, with JSON siblings `GET /report/{time-by-kind,checks,stages,
  funnel,failure-causes,postgres}`.

- **SPEC-4.3.49**: **Time by kind.** Total, mean, median and 95th-percentile duration, and share of attempt wall time, per step kind,
  as a stacked bar per day. The `unaccounted` remainder is its own segment.

- **SPEC-4.3.50**: **Checks.** Number of checks per attempt (mean and distribution); for each check label (`check` and each gate command) the count, median and 95th-percentile duration, and total time; for each check
  sub-step (`fmt`, `clippy`, `build`, `test`) the same. A check with unknown sub-steps is listed as such.

- **SPEC-4.3.51**: **Coding versus building versus checking.** Per action, the split of wall time into `coding`, `build`, `check`,
  Postgres start and health, push and CI wait.

- **SPEC-4.3.52**: **Postgres.** Time from start to healthy (median, 95th percentile, maximum), the count of starts that never became
  healthy, and the cause of the last such failure.

- **SPEC-4.3.53**: **Stages.** Duration per stage (`initial`, `retry-2`, `retry-3`, `ci-remediation`, `conflict-resolution`, `review`,
  `final`): count, median, 95th percentile.

- **SPEC-4.3.54**: **Funnel.** Of the issues in range, how many reached a terminal outcome on the first attempt, on the second, on the
  third, ended in `Needs Review`, ended in `Failed`, and never finished (`SPEC-3.14.8`). The counts sum to the
  number of issues in range; a mismatch is rendered as an error banner naming the difference.

- **SPEC-4.3.55**: **Failure causes.** Count per failed attempt by closed category: `test`, `compile`, `fmt-lint`, `timeout`,
  `push-diverged`, `hook`, `ci-infrastructure`, `review-no-verdict`, `other`. `other` is shown, never merged into
  another bucket, and a non-zero `other` count is linked to its attempts.

- **SPEC-4.3.56**: An attempt recorded before step data existed, or marked incomplete, is excluded from the duration statistics and
  counted in a visible "no step data" figure on every affected series. It is never counted as zero seconds.

#### Dashboard: in flight and CI failures

- **SPEC-4.3.57**: **In flight.** The dashboard shows the number of jobs in flight (`run_inflight_jobs`) and a row per
  job with its action, issue key, stage, current step, elapsed time measured from the job's own start in the run (when
  its `run_inflight_jobs` row was written, which is when it got its concurrency permit) rather than from the run's
  start, and the median elapsed time of the last 20 completed attempts of the same action and stage. A job over that
  median is highlighted, and a job over the session timeout fraction `0.8` is highlighted as at risk. With fewer than 3
  completed attempts the median reads "no history".

- **SPEC-4.3.58**: **Recent averages.** A graph of mean attempt duration by action over the last 7 days, and the time-by-kind stacked
  bar (`SPEC-4.3.48` through `SPEC-4.3.56`) for the same window, drawn from the same `report::` series as `/reports`.

- **SPEC-4.3.59**: **CI failures.** A table of every open CI failure: repository, workflow, job, triage bucket, infrastructure kind
  when one was stored, the PR (linked), the tracker issue (linked through the action's `link_template`), the
  remediation attempt count and the failure's state. Filterable by bucket and repository. A failure with no PR or no
  issue shows "none", visibly different from a failed lookup, which shows an error cell naming the cause and is
  logged at `warn`.

- **SPEC-4.3.60**: **Stuck work.** A count and list of issues the reconcile sweep corrected (`SPEC-3.12.3`) in the last 7 days.

- **SPEC-4.3.61**: A series that cannot be read renders an error panel naming the cause, not an empty chart.

#### App shell and navigation

- **SPEC-4.3.64**: Every HTML page served to a signed-in browser renders inside one shared layout template. The gate
  output and review evidence views (`SPEC-4.3.34`) render inside it too, with breadcrumbs back to their run, a Copy
  control and a "Raw text" link; the same paths still return the plain text, unchanged, for `?raw=1` and for any
  request that does not accept `text/html`. The layout has a side navigation, a top bar and a
  main region with `id="main"`, preceded by a "Skip to content" link to that region. The side navigation groups its
  entries as Operate (Overview `/`, Runs `/runs`, Actions `/actions`, Logs `/logs`) and Insights (Reports
  `/reports`), and has one Admin link to `GET /admin`. Each group is a disclosure the user can collapse. Until the
  user opens or closes a group, the group the account uses least starts collapsed, ranked by that account's page
  visits over the last 30 days (with no visits yet, the group with the fewest entries, ties to the later group),
  unless it holds the current page or it is the account's most-used group; the group holding the current page is
  always open. A group the user opens or closes stays that way, remembered
  per account. It marks the current page's entry with `aria-current="page"` (the Admin link on `/admin` and on every page it
  lists), and ends with a link to
  `GET /api/status` labeled "API (JSON)" and the running version. Every path reachable before this layout stays
  reachable at the same path with the same method.

  `GET /admin` is a page, not a menu: it lists Settings `/settings`, Secrets and access `/secrets`, Accounts
  `/settings/accounts` and System status `/status`, each as a link with a one-line description, and each of those
  pages shows breadcrumbs "Admin" then its own name.

- **SPEC-4.3.65**: At viewport widths of `761px` and wider, the side navigation stays in view while the page scrolls.
  The brand mark and app name at the top of the side navigation stay pinned there while the navigation's own list
  scrolls under them, and below `761px` they sit in the top bar beside the menu button. The Admin link, a "What is
  new" link shown while the account has not dismissed the latest entry (`SPEC-4.3.73`), the API link and the version
  and build line form a footer that stays pinned at the bottom of the side navigation, so only the groups between the
  brand and the footer scroll.
  Below `761px` it is hidden behind a menu button in the top bar that opens it as a dialog, from which every entry is one
  activation away; the dialog closes on Escape and on choosing an entry, and returns focus to the menu button.

- **SPEC-4.3.66**: The top bar stays at the top of the viewport while the page scrolls. It shows the activity status
  (idle, running with the number of jobs in flight, or paused) as a link to `/status`, the appearance controls
  (`SPEC-4.3.74`), and an account menu with the signed-in username, a link to Accounts and a Log out button that posts
  to `/logout`. Once the page has scrolled more than `48px`, the top bar condenses to the page title, the status
  indicator and the account menu, and it returns to full size when scrolled back above that point. The condensing is
  script-driven enhancement: without JavaScript the top bar stays full size.

- **SPEC-4.3.67**: Every page has exactly one `h1`, a one-line description under it, and its primary action, if it has
  one, beside the heading. A page below the top level of the navigation (run detail, job stream, action detail, edit
  and durations, the Accounts page) shows breadcrumbs from its navigation entry down to itself. Breadcrumbs, Back and
  Cancel controls are real links to fixed paths, never `history.back()`, so they work on a page opened from a link in
  an email or a notification.

- **SPEC-4.3.68**: `GET /runs` lists runs newest first with the run search of `SPEC-4.3.3` (summary text, the stream-log
  option, action, trigger source, recent-run window and the show-empty-runs option) under the same query parameters,
  and pages through results with real links. The dashboard keeps its recent-runs table and search, under the same
  parameters, and links to `/runs`.

- **SPEC-4.3.69**: `GET /actions` lists every configured action and the synthetic rows of `SPEC-4.3.2` with each row's
  kind, schedule, live pause, readiness and dependency-gate state, last run result and next run, and the same trigger,
  pause and resume controls the dashboard offers, plus a "New action" link to `/actions/new`. `POST /actions` is
  unchanged: a rejected save re-renders the editor in the POST response (`SPEC-4.3.8`).

- **SPEC-4.3.70**: Secrets, API keys and the access check share one page, `/secrets`, as three sections reached by
  tabs that are real links. `/access` still answers and shows the same page with the access-check section selected,
  and every form and post route of the three keeps its path and method. Accounts is reached from the Admin page
  (`SPEC-4.3.64`). The action detail page shows its durations and
  events as sections of the same page reached by tabs; their existing paths still answer.

- **SPEC-4.3.71**: A browser sent to `/login` from a page that needed a session returns to that page after a
  successful sign-in and second factor. The return target is carried as a relative path that must begin with a single
  `/`; any other value (an absolute URL, a scheme-relative `//` path, a path under `/api/`) is discarded and the browser
  lands on `/`.

#### Collapsible sections and the update tour

- **SPEC-4.3.72**: Secondary panels that a page shows below its primary content (the step timing on run detail, each
  report group under "Where the time goes", the outcome table on run detail, the advanced options of an action form)
  are disclosures built on `details` and `summary`, so they open and close without JavaScript. Each closed disclosure's
  summary line shows the one figure that matters most from inside it. Primary content is never collapsed by default,
  a page with three or more disclosures offers "Expand all", and the open or closed state of each is remembered per
  account.

- **SPEC-4.3.73**: The first time an account signs in after an upgrade whose release declares a "what is new" entry,
  the Overview opens a modal dialog stepping through that entry's slides (where moved pages and controls now are, and
  how new views work), with a step count, Back, Next, Skip and Done. The dialog keeps one height across all slides,
  sits in a corner rather than over the page center, and each slide highlights the page element it describes by
  dimming the rest of the page around it (the dimming is one fixed overlay that follows the element's
  position as the page or the side navigation scrolls, so a scrolling container never clips it; a small element also gets an accent outline; the side navigation and top
  bar are spotlighted only, never outlined, and a collapsed
  group or section holding the element is opened first; when a slide is presented, the page scrolls once so the
  element sits fully in view a little above the middle of the space below the top bar, unless it is part of the
  pinned side navigation or top bar); a slide also shows a short looping illustration of that element in use,
  which stays still when the browser asks for reduced motion. The dialog has `role="dialog"` and
  `aria-modal="true"`, keeps keyboard focus inside itself, closes on Escape and returns focus to where it was. The
  dialog has a "Do not show this again" checkbox, ticked by default. Closing it by Skip, Done or Escape with the box
  ticked records the entry as dismissed for that account, so the dialog does not open on its own again; closing it with
  the box unticked records the entry as not dismissed (clearing any earlier dismissal), so the dialog opens again on the
  account's next Overview visit, including the first one after its next sign-in. The side navigation footer shows its
  "What is new" link only while the account has not dismissed the latest entry: dismissing removes the link without a
  page reload, and a release that declares a new entry brings it back. Whenever a release declares an entry, the
  account menu has a "What is new" item and `/settings` has a "Show the What is new tour again" link, and either
  reopens the latest entry at any time, dismissed or not. No slide's text names the footer link as a place to reopen
  the tour. The dialog never blocks a page other than the Overview, and a
  release with no entry shows nothing.

#### Appearance: palettes and color modes

- **SPEC-4.3.74**: Every page, signed-in or not (the landing page, `/login`, `/login/2fa`, `/setup`,
  `/account/2fa/setup`, `/invite/{token}` and the error pages of `SPEC-4.3.40` included), takes its colors only from one
  set of named color tokens, defined once. The token set covers at least: page background, panel, raised surface,
  divider, text, secondary text, accent, text on accent, control border, focus indicator, and the success, warning,
  danger and info status colors. No template or stylesheet outside that one definition uses a literal color, except the
  QR code's white quiet zone.

- **SPEC-4.3.75**: Six palettes define the token set, each with a light and a dark variant: Clarence (the default),
  Graphite, Phosphor, Dusk, Gruvbox and High contrast. In every one of the twelve variants, text, secondary text,
  accent text and each status color reach a contrast ratio of at least `4.5:1` against every background they are drawn
  on, and control borders and the focus indicator reach at least `3:1` against the surfaces next to them (Web Content Accessibility Guidelines 2.2
  success criteria 1.4.3 and 1.4.11). A unit test computes every such pair from the token definitions and fails on any
  pair below its minimum.

- **SPEC-4.3.76**: The appearance controls offer the palette and a three-way color mode: System, Light and Dark. System
  follows the browser's `prefers-color-scheme` and changes with it while the page is open. The choice is stored in a
  first-party cookie (`SameSite=Lax`; it holds no secret) that the server reads on every
  request, including signed-out ones, and writes into the root element as attributes, so the first paint already uses
  the chosen palette and mode with no flash and no script required. With no cookie, the palette is Clarence and the mode
  is Dark.

- **SPEC-4.3.77**: The page's `color-scheme` follows the active mode, so native form controls, date pickers and
  scrollbars match it, and every scrolling region (the page itself, the side navigation, wide tables, the job stream)
  colors its scrollbar from the control-border and background tokens.

- **SPEC-4.3.78**: Status is never carried by color alone: every status badge, banner and table cell pairs its color
  with a text label and an inline SVG icon from one fixed set (success, failure, warning, information, running, paused,
  cancelled), and decorative icons are hidden from assistive technology. Typed characters stand in for icons nowhere.

- **SPEC-4.3.85**: The appearance controls of `SPEC-4.3.76` also offer a form layout: Two columns (the default) or One
  column. The choice is stored in a first-party `form_layout` cookie (`SameSite=Lax`; it holds no secret) whose value
  is `two` or `one`, and the server reads it on every request and renders the chosen layout, so the first paint already
  uses it with no layout shift and no script required. A missing or unknown value means Two columns. Two columns lays
  the structured editors out as `SPEC-4.3.84` describes. One column puts their cards in a single column capped at
  `760px` wide, with the row of form actions below the fields.

- **SPEC-4.3.86**: In each settings card grid that shows more than one column (on `GET /admin`, on `/settings` and in
  the structured editors of `SPEC-4.3.84`), every card is as tall as the tallest card in the whole grid, across all
  rows, not only the tallest card in its own row. A grid that shows one column, at a narrow width or under the One
  column layout of `SPEC-4.3.85`, keeps each card at its own height.

#### Dashboard: in-flight views

- **SPEC-4.3.79**: The in-flight list of `SPEC-4.3.57` has two views, chosen by a control beside its heading and kept
  in the appearance cookie of `SPEC-4.3.76`. Comfortable (the default) shows one row per job with its issue key,
  action, a horizontal timeline of the attempt's recorded steps (`SPEC-3.14.1`) with the current step marked as in
  progress, the elapsed time and a link to the job stream. Compact shows the same jobs as a table of issue key, action,
  current step in words, elapsed time and the stream link, with no timeline. Both views carry every field and highlight
  that `SPEC-4.3.57` requires. Any motion in the timeline stops when the browser asks for reduced motion.

#### Accessibility

- **SPEC-4.3.80**: Every page meets Web Content Accessibility Guidelines 2.2 Level AA in each palette and mode. In particular: every form control has a
  visible label tied to it, and a field error is tied to its field with `aria-describedby` and marks it
  `aria-invalid`; every control is reachable and operable by keyboard alone with a visible focus indicator; interactive
  targets are at least `24` by `24` CSS pixels; a live region announces the result of an action that updates the page
  without a reload; and no page scrolls sideways at a width of `320px` except inside a table or the job stream.

### 4.4 Webhooks

| Path                                         | Purpose                                         |
| -------------------------------------------- | ----------------------------------------------- |
| `POST /webhooks/{provider}/triage/{source}`  | CI-failure, success and pull-request deliveries |
| `POST /webhooks/{provider}/comment/{source}` | Comment commands                                |

- **SPEC-4.4.1**: `{provider}` is `forgejo` or `github`; `{source}` names a configured source. Unknown provider, unknown source, a source
  configured for a different provider, or a disabled listener returns 404. Pipeline order and responses:

1. **SPEC-4.4.2**: Per-source fixed-window rate limit (`rate_limit_per_min`, default 60): 429.

2. **SPEC-4.4.3**: Resolve the source's HMAC secret from the secrets store; missing or unresolvable: 401.

3. **SPEC-4.4.4**: Verify the HMAC-SHA256 hex signature over the raw body, constant time. Forgejo: `X-Forgejo-Signature`. GitHub:
   `X-Hub-Signature-256` with a `sha256=` prefix. Mismatch or missing: 401.

4. **SPEC-4.4.5**: Require the delivery id header (`X-Forgejo-Delivery` / `X-GitHub-Delivery`): missing 400; seen within
   `replay_window_secs` (default 300, shared across both listeners): 409.

5. **SPEC-4.4.6**: Event type header (`X-Forgejo-Event` / `X-GitHub-Event`) selects the handler. Unparseable payload: 400.

6. **SPEC-4.4.7**: Accepted failure events: 202. Authenticated events that are not actionable: 200 and dropped.

7. **SPEC-4.4.8**: Two gates run between replay (point 4) and event dispatch (point 5), both accept-and-drop (2xx) rather than reject:
   a hit on global pause, the pause of the synthetic action the event belongs to (SPEC-3.5.1), or a failed pause read;
   and a configured Claude login that needs renewing. Both still record the delivery id as seen, since a retry could
   not help either way. A delivery dropped by a pause is logged at `warn` naming its delivery id and event, and records
   a warning event on the pausing action, once per hour while it repeats unchanged.

8. **SPEC-4.4.9**: With peering enabled, a claim runs after the gates of point 7 and before event dispatch (point 5), and decides
   whether this instance processes the event (`SPEC-3.17.8`). A lost claim returns 200 and drops the delivery; a
   bypassed claim proceeds.

#### Ingress pipeline, types and shared primitives

- **SPEC-4.4.10**: `WebhookProvider` (`forgejo` or `github`, the `{provider}` path segment) owns its own signature header, delivery-id
  header, event-type header and signature-verification scheme; both providers share the pipeline in SPEC-4.4.1 through SPEC-4.4.46 (auth,
  replay, rate limit, pause) and converge on the same internal event types downstream.

- **SPEC-4.4.11**: A GitHub delivery sent with GitHub's default content type arrives form-encoded (`payload=<url-encoded JSON>`); it is
  decoded back to raw JSON only after signature verification, since the signature covers the original raw body.

- **SPEC-4.4.12**: A GitHub `workflow_run` delivery is mapped onto the same internal action-run payload shape a Forgejo Action-run
  delivery produces, so one dispatch path serves both forges.

- **SPEC-4.4.13**: One fixed-window rate limiter is built per configured source, so one source exhausting its budget never 429s
  another.

#### CI-failure triage and mint dispatch

- **SPEC-4.4.14**: Before triage runs, a failing run's fingerprinted tests are checked against the `ci_failures` store: a match on an
  `open` row attaches a new sighting with no `claude` call and no mint; a match on a `resolved` row reopens it and
  re-triages it as a regression; no match falls through to classification, after one legacy-adoption lookup (an issue
  minted before the store existed).

- **SPEC-4.4.15**: Whether the failing commit sits on an open PR is resolved before the store-match dispatch; a lookup failure here is
  a routing failure, never silently folded into "no open PR" the way the advisory open-PR check fed to the classifier
  degrades to `false` on a lookup failure or an underivable forge host.

- **SPEC-4.4.16**: An issue's live YouTrack `State` is re-checked before treating an `open` store row's reappearance as a regression,
  so the store never reopens an issue the resolve-on-merge workflow (`SPEC-3.3.8` through `SPEC-3.3.19`) already closed; a `State` read
  failure is never read as "still open".

- **SPEC-4.4.17**: A fresh mint or a legacy adoption records a new `ci_failures` row together with its failing tests and the
  triggering run; the caps/attempt ledger advances only on a genuine new mint, never on an attach or a reopen.

#### PR-comment routing and automerge

- **SPEC-4.4.18**: A PR comment is posted through credentials materialized and scoped to the call (`SPEC-7.2.1` through `SPEC-7.2.4`), using the GitHub or
  Forgejo backend the source is configured for.

- **SPEC-4.4.19**: A failure on the agent's own open PR either re-queues the issue or, past a fix-attempt ceiling, flags it `Needs
  Review`; a re-queue is suppressed in favor of `Needs Review` when the new failure's fingerprint set repeats the
  immediately preceding attempt (the loop-breaker).

- **SPEC-4.4.20**: A failure on a human-authored open PR is handled only when `webhook.pr_analysis` is true (`SPEC-4.4.39` through `SPEC-4.4.46`). It then
  routes by whether its tests overlap an existing `ci_failures` row: an open match attaches (after re-checking the
  issue is not already resolved) and comments the PR; a resolved match reopens and comments; a first sighting or a
  `pr_only` match records a `pr_only` row and comments the PR with the analysis. It never mints an issue.

- **SPEC-4.4.21**: On an automerge conflict (an `update_pr_branch` failure), a configured conflict-auto-resolve dispatch sends a
  synthetic command to the comment listener (`SPEC-4.4.31` through `SPEC-4.4.38`) instead of leaving a "needs a human" comment.

- **SPEC-4.4.22**: An automerge outcome (conflict dispatch, behind-base update/merge, or clean merge) is recorded and its comment
  posted exactly once per decision, guarded against double-posting.

- **SPEC-4.4.23**: A PR whose row is `ready` (`finalize` observed `Finalized::CodeReview`: the run that owns it reported success and
  the PR was promoted from draft to ready) stays eligible for automerge on both the webhook decision path and the
  periodic reconciler. Its CI status is read, and a green, mergeable PR is merged. While CI is pending or failing,
  automerge posts no comment for it. Only a `salvaged` or `failed` row, or a PR the forge reports as a draft, is
  excluded from merging.

- **SPEC-4.4.24**: Automerge takes one setting, "Branch must be up to date before automerging", with three values: `match forge`
  (default), `require` and `don't require`.
  - `require`: a behind-base PR has its branch updated (once per decision, one comment) and is merged only after it
    is current.
  - `don't require`: a green, mergeable PR is merged even when behind base, and automerge never updates its branch.
  - `match forge`: on Forgejo, the effective value is the base branch's `block_on_outdated_branch`. On GitHub, the
    rule is not readable through `gh`, so it behaves as `don't require`, and a merge the forge refuses is logged and
    commented with the forge's reason, never treated as success.

- **SPEC-4.4.25**: A PR whose row is `failed` (`SPEC-3.3.8` through `SPEC-3.3.19`: `finalize` ended the run that owns it in `Failed`, a gate failure
  included) is skipped before any status read, on both the webhook decision path and the periodic reconciler: no
  branch update, no conflict-resolution dispatch, no merge, no comment. The skip is logged at `info` naming the
  issue key and the PR number. This holds even when the PR is no longer a draft.

- **SPEC-4.4.26**: A PR the forge reports as a draft never has its branch updated by automerge, is never commented on by it, and is
  never merged by it, whatever its reported state, mergeable flag, or behind-base flag: a green, mergeable,
  not-behind-base draft is a no-action outcome just like a green, behind-base one, on either the webhook decision
  path or the periodic reconciler. An unreported draft flag is treated as not-a-draft.

#### Action-run success and pull-request delivery consumption

- **SPEC-4.4.27**: A verified terminal (`closed`) pull-request delivery and a verified `success`/`recover` Action-run delivery are
  each dispatched onto their own channel; with no channel configured the handler acks and drops with a log rather than
  failing the delivery.

- **SPEC-4.4.28**: A merged agent PR records the outcome and leaves the issue `State` to the YouTrack resolve-on-merge workflow
  (`SPEC-3.3.8` through `SPEC-3.3.19`); a closed-but-unmerged agent PR records the outcome so it stops counting toward open-PR routing.

- **SPEC-4.4.29**: A success/recover event resolves to its agent PR, if any, and re-triggers the SPEC-4.4.18 through SPEC-4.4.26 automerge decision now
  that a check just went green.

- **SPEC-4.4.30**: A repository-level fault (for example an unreachable forge) notifies every open agent PR tracked for that
  repository rather than failing silently per event.

#### Comment-command webhooks

- **SPEC-4.4.31**: `POST /webhooks/{provider}/comment/{source}` is a second, independent listener sharing the pipeline mechanics in
  SPEC-4.4.1 through SPEC-4.4.46 (provider/source resolution, rate limit, HMAC verify, delivery/replay, pause gate) and the same replay store,
  rate-limiter type and allow-list matcher as the triage listener, but its own write token and pause switch. A GitHub
  delivery that is not `issue_comment` (except `ping`) is acked and dropped before parsing.

- **SPEC-4.4.32**: A comment is a command only when its first line opens with the configured `trigger` followed by whitespace or
  end-of-line; an empty or `help` instruction is a help request, and one over `max_instruction_chars` is refused by
  name. A delivery is dropped (2xx, logged, never a command) when its action is not `created`, its repository is not
  allow-listed, or its author is a configured bot login.

- **SPEC-4.4.33**: Authorization is a live read of the commenter's repository permission against the forge, never cached; the read
  failing, or ranking below `allowed_permissions`, denies (fail closed). A synthetic (runner-dispatched) command skips
  only this check. At most one denial reply is sent per (repository, commenter) per window.

- **SPEC-4.4.34**: A comment command is one-shot: its effective per-key attempt cap is one, and that same counter is the redelivery
  guard, keyed by a hash of (repository, PR/issue number, comment id). Admission also checks the shared daily run
  ledger. A refusal before admission (login required, over cap) advances no counter and runs no `claude`, and replies
  naming the reason. At most one comment job per thread runs at a time; a second command is told so and dropped.

- **SPEC-4.4.35**: A command on an open pull request clones the PR's head branch, writes the instruction verbatim to a file outside the work
  tree, runs Claude, then a decision gate classifies the result as no changes, unresolved conflicts, a measurement
  failure, too big (over `max_files` / `max_lines`), or a push; only a push pushes and posts a push comment
  (`SPEC-4.4.27` through `SPEC-4.4.30`-adjacent).

- **SPEC-4.4.36**: A plain-issue command clones nothing and runs no agent: it mints a YouTrack issue carrying the instruction verbatim,
  sets `State` then the `AI Agent` field to the queued value last, and replies naming the minted key.

- **SPEC-4.4.37**: Every reply opens with `@<commenter>` and a one-word verdict line: `**Done.**` (a commit reached the
  PR, or the request was filed), `**No.**` (refused, no change, or too large to push unattended), `**Blocked.**`
  (anything that stopped it), and `**Started.**` for the acknowledgement posted once an instruction is admitted,
  before any work. The usage reply has no verdict; a synthetic command mentions no one and posts no acknowledgement.

- **SPEC-4.4.38**: Every outcome replies on the originating thread; a served command records one `job_outcomes` row and finalizes
  through the run guard.

#### CI-failure triage scope

- **SPEC-4.4.39**: A failed Action run is triaged (log analysis, store match, issue mint) only when the branch it ran on is in the
  repository's `webhook.triage_branches`: a map from repository pattern (exact `owner/repo`, `owner/*`, or `*`; the
  most specific match wins) to a list of branch names. The default is `main` and `develop`.

- **SPEC-4.4.40**: A failed run on any other branch, including `specification` and every working branch, is acknowledged and dropped
  before any `claude` call, store write or mint. The drop is logged at `info` naming the repository, run and branch,
  and records a webhook run row stating the branch and the setting that excluded it.

- **SPEC-4.4.41**: The branch is read from the run log's environment dump. A run whose branch cannot be derived is not dropped: it is
  a failure, logged at `error` with the run, and its webhook run row finishes as failed.

- **SPEC-4.4.42**: A failure on the agent's own open PR is not affected by this scope: it keeps the routing of `SPEC-4.4.18` through `SPEC-4.4.26` (re-queue,
  ceiling, loop-breaker).

- **SPEC-4.4.43**: A failure on a human-authored open PR is analyzed and commented on (the third bullet of `SPEC-4.4.18` through `SPEC-4.4.26`) only when
  `webhook.pr_analysis` is true; the default is false. When false, the failure is not analyzed, not commented on, and
  mints nothing; the drop is logged at `info` naming the repository, run and PR. The branch list above does not
  apply to this setting. A human-authored PR's failure never mints an issue, even when it is seen on a second branch:
  `SPEC-4.4.18` through `SPEC-4.4.26`'s promotion of a `pr_only` row to a minted issue does not apply.

- **SPEC-4.4.44**: Three settings, named for what each does:
  - `mint.detect_fixable` (`enabled`; Issue minting section) decides
    whether the deterministic detectors run. When true, a detector match is minted as `auto_fix` (`Auto-fix:` title,
    runner-spec body, no analysis). When false, no detector runs and the failure goes to the analysis pass and is
    minted as `CI failure:`.
  - `webhook.queue_fix_issues` (Webhook sources section) decides whether a created
    `code_fix` or `auto_fix` issue gets `AI Agent` set to the queued value. When false, the issue is still created
    and `AI Agent` stays unset.
  - `webhook.mint_issues` (Webhook sources section, default true) decides whether triage creates any tracker issue.
    When false, no issue of any bucket is created (`code_fix`, `auto_fix`, `human_action`) and no existing issue is
    reopened as a regression; fingerprinting, the store match, the analysis pass, open-PR routing (a failure on the
    agent's own PR still re-queues its issue) and PR comments run as before, and the run's summary names the failure
    it did not mint. It is the switch for stopping minting while automerge keeps running; pausing `webhook-triage`
    also stops triage itself.
    Only `webhook.mint_issues` decides whether an issue is created.

- **SPEC-4.4.45**: A detector matches only when the log shows a failure the runner can fix mechanically; today that is the `cargo-fmt`
  signature. A failed workflow with no such signature, whatever its name, is not an `auto_fix`; it goes to the
  analysis pass. There is no workflow-name setting.

- **SPEC-4.4.46**: Every field of every Settings section that more than one action reads, and in particular Issue minting, has a row in
  that section's notes table, and the table states which actions read the field. The table has one column per action
  (`webhook-triage`, `webhook-comment`) holding a checkmark where that action reads the field, or a single "Used by"
  column naming the actions in words. A field no action reads is not listed.

### 4.5 MCP tools

- **SPEC-4.5.1**: Eight read-only tools, served over stdio (`mcp stdio`) and, when enabled, Streamable HTTP at `/mcp`: `get_status`,
  `list_runs`, `get_run`, `get_attempts`, `get_stream_log`, `get_gate_output`, `list_ci_failures`, `get_ci_failure`. Each is annotated
  `read_only_hint = true, destructive_hint = false`; none writes anything. `list_runs` / `list_ci_failures`'s `limit`
  defaults to 20, capped at 100; `get_stream_log`'s `tail_lines` defaults to 200, capped at 2000. Limits above the
  maximum are rejected, not clamped, so a caller is told its request was too large rather than silently handed a
  truncated answer it could mistake for the whole picture. `get_status`'s result carries `"source": "database"` and
  makes no claim about whether the daemon process itself is running, distinguishing it from the CLI `status` command's
  daemonless path (same `state::status_blocks` assembly, with its own `daemon` / `socket_expected_at` keys layered on
  top) and from `/api/status` (4.2).

- **SPEC-4.5.2**: `get_stream_log` rejects a recorded path that, canonicalized, resolves outside the canonicalized logs directory,
  the same symlink-escape defense a write path would need. It returns one of three distinct error cases: no job
  outcome recorded for the run/job/attempt, a recorded path with no stream log, or a file the retention sweep has
  since removed; none of the three is a bare "not found". A successful read tails the content to `tail_lines` lines
  and then, if still over the whole-response cap (256 KiB), trims further from the front to the nearest UTF-8
  character boundary; the result states `total_lines`, `returned_lines` and whether either step truncated. Stream
  logs are returned unredacted (the caller already has full container access via `docker compose exec`, over stdio) or
  is otherwise relying on the authenticated bearer grant below standing in for that access, over HTTP.

- **SPEC-4.5.3**: `get_gate_output` (`SPEC-3.3.20` through `SPEC-3.3.25`, `SPEC-4.3.32` through `SPEC-4.3.37`) returns the full stored output of a job attempt's failed
  verification gate (and its base-branch section when one was stored), already redacted and escape-stripped at write time; an attempt whose gate never failed, or an
  unknown run/job/attempt, is an error rather than an empty result. Unlike `get_stream_log`, the path it reads is
  built directly from the `job_key` argument (`ClaudeInvoker::gate_output_path`) rather than read back from a
  DB-recorded column, so the canonicalize-and-contain check is load-bearing here rather than only defense-in-depth,
  and the same check rejects a `job_key` crafted to walk outside the logs directory.

- **SPEC-4.5.4**: The HTTP listener (`[mcp].enabled`) wraps the same tool set behind the `mcp-web` crate's own local-account, OAuth 2.1
  and bearer layer, a separate account store from the web UI's `web_admin`/`web_accounts` (7.9): granting MCP access is
  a narrower, read-only grant that must not share credentials or sessions with a full dashboard login. It serves OAuth
  discovery under `/.well-known/`, and restricts the `Host` header to the authority of `public_url` plus
  `[mcp].allowed_hosts`. Two key files (`mcp-master.key` encrypting its own `mcp-web.db`, `mcp-session.key` signing its
  sessions) are generated once under the config directory on first start with the listener enabled, mode `0600`,
  `create_new` so a concurrent first start cannot race a second generation; a present but corrupt file fails loudly
  rather than silently regenerating, the same discipline `secrets.key` follows (7.1) applied to an unrelated key pair.
  Its account/session/OAuth state lives in its own `mcp-web.db` under the data directory, entirely separate from
  `state.db` or the configured `[database]` backend. A missing `public_url` or a corrupt key file fails only this
  listener, logged at `error`; the rest of the daemon runs unaffected. See `docs/conventions/mcp.md` for the full
  narrative (dependency footprint, the `AlwaysConnected` upstream-directory trivial implementation, TOTP being
  optional for this account store where it is mandatory for the dashboard's).

### 4.6 On-demand access check

- **SPEC-4.6.1**: One service answers, without queueing a job, whether the runner has the access it would need, behind three surfaces
  that cannot drift because they call the same function: the `/access` page, `POST /api/access/check` (4.2), and
  `claude-run access check` (4.1, non-zero exit on any failed probe). No secret value ever leaves the module: a row
  names the secret, the probe and the failure text only, never a token.

- **SPEC-4.6.2**: A request names zero or more of `secret`, `host`, `repo`, `project`; naming neither `repo` nor `project` is the
  aggregate form, checking every enabled `youtrack` action's credential, the projects its own query reaches (capped at
  10 projects per action; reaching more adds its own row saying so, rather than truncating silently, and names a
  project to check the rest), and the repos those projects' VCS bindings resolve to. Each row's `kind` is one of
  `identity` (is the credential still valid), `project` (a YouTrack project reads), `vcs` (a project's VCS binding
  resolves to a host and repo path), `query` (the action's own query executes under the credential), `repo` (a forge
  repo passes both read-scope categories `Forge::repo_access` checks), `write` (a capability only a mutation could
  prove), or `setup` (the check itself could not be set up). Its `outcome` is `pass`, `fail`, or `unverifiable`:
  `unverifiable` is deliberately not a failure, since it is the honest answer for a capability (opening a PR, writing
  the tracker's `AI Agent` field, a `State` transition, a pickup comment) that only a real write would prove, and a
  write probe would leave a real issue or PR behind. A missing `yt` / `fj` binary is reported as a `setup` row rather
  than a 500; with no enabled `youtrack` action to check at all, that "nothing to check" row wins over reporting the
  CLI absent, since it is the more useful answer.

- **SPEC-4.6.3**: Credentials are materialized into their own scratch directory exactly as a job's `JobCredentials::materialize`
  does (7.2), keyed by the resolved host, and scrubbed when the probe's guard drops, so the check exercises the real
  per-job credential path rather than falling back to ambient host auth by accident. A repo probe auto-routes to the
  GitHub or Forgejo backend by host, the same routing a job's own forge selection uses (SPEC-3.3.8 through SPEC-3.3.19): `github.com` or a
  listed `github.hosts` entry uses the GitHub token, any other host uses the Forgejo token. The probe order per
  action is identity, then the write row, then (aggregate) the project list, then per project: project read, VCS
  binding, and the project-scoped query; discovered repos are probed last. A YouTrack project the token cannot read
  and one that does not exist are reported identically by the tracker (HTTP 400 `invalid_query`, not 401/403); the
  row's remediation says so explicitly rather than leaving the raw text to read as a query syntax error.

- **SPEC-4.6.4**: Recovery markers: `retain_access_recoveries` drops a poll-time access-recovery event when the repo it names is not
  currently in an open failure, so a success marker is recorded only on a fail-to-pass transition (3.3) instead of
  once per poll forever, while still clearing the dashboard's open-failure banner.

## 5. Data model

### 5.1 Query portability layer

- **SPEC-5.1.1**: `src/db.rs` opens the ONE `sqlx::AnyPool` (`DbPool`) either backend uses, so no module outside it names a backend
  type; `Any` forwards SQL unchanged, so `db::q` is the chokepoint every statement passes through. It renumbers `?` /
  `?N` placeholders into Postgres's `$n` form and expands the two dialect-neutral functions call sites are written in,
  `strpos(haystack, needle)` and `elapsed_seconds(from, to)`; everything else (`COALESCE`, `ON CONFLICT DO NOTHING`,
  `CAST(... AS BIGINT)` around a `SUM()`, `<table>.<col>` on the right of a `DO UPDATE SET`, no negative `LIMIT`) is
  spelled portably in place at the call site instead. `db::flag` decodes an integer 0/1 column to `bool`, since `Any`
  will not coerce that conversion itself.

### 5.2 Schema reference

- **SPEC-5.2.1**: The table above is the canonical column reference every `src/state.rs` read and write implements; a function there
  that inserts, updates, selects or deletes rows of one of those tables implements that table's row lifecycle, unless
  a more specific requirement elsewhere in this document (for example 3.1, 3.7, 7.1, 7.9 or 7.10) already governs that
  behavior, in which case the more specific section is the citation of record. The `settings` and `secrets` tables are
  further specified in 6.3 and 7.1 respectively.

### 5.3 Backend import

- **SPEC-5.3.1**: `claude-run import` (`src/import.rs`) carries the data over when an operator switches backends, since selecting
  Postgres only opens an empty instance. The copy is schema-driven, not typed per column: the source's own
  `pragma_table_info` gives the column list and the declared type that decides the Rust type each value round-trips
  as. `import::TABLES` is the hand-maintained foreign-key order, checked against the live catalog on every import (so
  a new table fails the copy instead of being silently left behind); `IDENTITY_COLUMNS` lists the Postgres sequences
  advanced past the copied ids, without which the daemon's first insert after the import would collide with imported
  history. The source opens `mode=ro` and is never written; the whole copy runs in one transaction; a target already
  holding rows is refused unless `--allow-nonempty`; per-table source/copied/target counts are printed and checked
  before the commit; and a source whose schema is older than the running build is refused, naming every missing
  column, because a read-only open cannot apply the pending SQLite migrations.

### 5.4 Schema migrations and parity

- **SPEC-5.4.1**: `claude-run migrate` and every other entry point that opens the pool run the embedded migrators in `migrations/sqlite/`
  and `migrations/postgres/` at open. The SQLite chain is the original incremental files, byte-identical so a deployed
  `state.db` matches its recorded checksums and re-runs nothing; the Postgres chain is a hand-written squash of the
  same end state (`BIGINT` for every integer, `DOUBLE PRECISION` for `REAL`, `BYTEA` for `BLOB`,
  `GENERATED BY DEFAULT AS IDENTITY` for the autoincrement keys, boolean-ish columns left as integer 0/1). A schema
  change adds a new incremental file to BOTH directories with the same end schema on both sides; a test asserts the
  two chains end on an identical schema, so a one-sided migration fails the suite instead of surfacing only against
  the backend nobody tested.

### 5.5 Unified error type

- **SPEC-5.5.1**: `src/error.rs` defines the one `Error` enum, and its `Result<T>` alias, every fallible path in the binary returns:
  `#[from]` conversions fold `io`, `serde_yaml`, `serde_json`, `sqlx::Error`, `sqlx::migrate::MigrateError` and
  `anyhow::Error` into it so a leaf call site can propagate with `?` without naming its own error type, while the
  domain-specific variants (action validation, snippet and provider-CLI failures, the per-run issue-creation cap,
  secret resolution) carry structured fields (name, field, path, exit code, stderr) so the closed failure message a
  caller renders names the specific thing that went wrong instead of a generic wrapper message.

### 5.6 Postgres test fixture

With `CLAUDE_RUN_TEST_DATABASE_URL` set, every test fixture pool runs on that PostgreSQL server (`db::test_pool`). The
shared contract for such fixtures is section 12 of the `common` specification, which isolates each test in a schema of
its own; claude-run deviates to a database-per-test clone because replaying the ~130-statement migration
set per test was 94% of the CI job's wall time and failed under load. The requirements below are claude-run's
implementation.

- **SPEC-5.6.1**: Each fixture pool MUST get a disposable database of its own on the server, named from the process id
  and a per-process counter, reached by replacing the database path of `CLAUDE_RUN_TEST_DATABASE_URL`. Its tables live
  in the default `public` schema, so no `search_path` is set. `CLAUDE_RUN_TEST_DATABASE_URL` itself names the
  maintenance database, on which the clone and drop statements run.

- **SPEC-5.6.2**: The fixture MUST build one template database per test process, migrated once by running the SQL of
  `POSTGRES_MIGRATOR` joined in version order (not the migrator itself, so no `_sqlx_migrations` rows), and MUST NOT
  rebuild it per test. Each test MUST get its database with `CREATE DATABASE <name> TEMPLATE <template>`, a block copy,
  rather than replaying the schema.

- **SPEC-5.6.3**: The clone MUST run on one connection to the maintenance database (`CREATE DATABASE` cannot run in a
  transaction). A fixture database therefore holds the schema but no `_sqlx_migrations` rows.

- **SPEC-5.6.4**: The fixture MUST drop its database with `DROP DATABASE IF EXISTS` when the last handle of the pool is
  dropped or the pool is closed. One worker thread per test process does all the dropping over a single connection to
  the maintenance database, so cleanup adds one server connection however many tests run in parallel. Before each drop
  it MUST terminate any backend still attached to that database with `pg_terminate_backend` (the pool fired its close
  event, but a loaded durable server can lag reaping the last backends, which would make every `DROP DATABASE` hit
  `55006`, "being accessed by other users", and burn the retry window per drop until the single-connection worker falls
  hopelessly behind); no `DROP DATABASE ... (FORCE)`. `DROP DATABASE` names one database and cannot run in a
  transaction, so a drained backlog is dropped one statement at a time; a drop that still loses the teardown race is
  retried briefly. A failing drop leaves that one database leaked but MUST NOT strand the rest of the batch. It is a
  thread of its own because the test's runtime is gone by then. The test that asserts the drop path removes a database
  MUST drive the drop directly (close the pool, then terminate and drop) rather than race this shared single-connection
  worker under full-suite load, which on a contended runner lags arbitrarily and is not a correctness signal.

- **SPEC-5.6.5**: A failed drop MUST print one line to standard error naming the database it was dropping and the
  database error, then leak it (harmless: the server is a throwaway container discarded on teardown).

- **SPEC-5.6.6**: Once per test process, before the template is created, the fixture MUST fail naming the database when
  the maintenance database's `public._sqlx_migrations` exists, since that marks a database a runner has migrated.

- **SPEC-5.6.7**: A test MUST apply `POSTGRES_MIGRATOR` itself into a fresh database of its own and assert that it
  recorded every migration, so the production path stays exercised while fixtures clone the template.

- **SPEC-5.6.8**: The Postgres CI leg MUST re-run only the test files that build a DB pool
  (`scripts/postgres-test-filters.txt`); the SQLite leg runs the whole suite. SQL runs only through a DB pool, so this
  keeps every SQL-executing test on both backends while sparing the pure-logic tests a redundant second run. A guard
  test MUST fail if a source file gains a DB test no filter covers, or if a filter matches no DB-touching module.

- **SPEC-5.6.9**: The Postgres CI leg's `--test-threads` count MUST be capped at 8, independent of the runner's
  `CI_JOBS`, for two reasons: so the thread count times a fixture pool's `max_connections` stays well under the
  managed Postgres service's unconfigured `max_connections` (100), and so the threads themselves do not contend
  for CPU badly enough to starve a sibling task on the same per-test pool past its own `acquire_timeout`. Scaling
  the thread count straight off `CI_JOBS` with no ceiling starved the service's connection slots on a HEAVY/MASSIVE
  runner, surfacing only as a bare `PoolTimedOut` once sqlx's retry loop exhausted its `acquire_timeout` against the
  connection-limit refusal; a looser cap of 16 was tried first and still left tests timing out acquiring from their
  OWN per-test pool under CPU contention between threads, not the service's connection ceiling.

- **SPEC-5.6.10**: The SQLite CI leg's `RUST_TEST_THREADS` MUST be capped at 8 too, independent of
  `NEXTEST_TEST_THREADS`, for the same CPU-contention reason as `SPEC-5.6.9`'s second half: `test_sqlite_pool()`'s
  single-connection fixture tolerates a CPU-starved background rollback only up to its own `acquire_timeout` (120s),
  and an uncapped thread count on a HEAVY/MASSIVE runner contends for CPU badly enough to starve a sibling test's
  acquire past even that raised timeout, the same mechanism `SPEC-5.6.9` already had to lower its own cap from 16 to
  8 to tolerate.

- **SPEC-5.6.11**: Every fixture's `CREATE DATABASE ... TEMPLATE` clone step MUST go through `clone_fixture_database`,
  the one path that runs the statement under a process-wide async lock held only for that statement and released
  before the caller's pool connects, instead of relying on `run_database_statement_with_retry`'s `55006` polling loop
  to arbitrate this process's own concurrent clones against each other. Postgres allows only one clone from a given
  template at a time, so eight test threads cloning simultaneously under `SPEC-5.6.9` otherwise fight over the
  template and whichever clones lose for the whole 60s retry deadline fail the test (run #1194). A fixture that clones
  a database of its own directly, bypassing `clone_fixture_database`, reintroduces that race against `test_pg_pool_at`
  in the same parallel test binary even though its own clones are serialized. `run_database_statement_with_retry`
  stays in place for the `DROP DATABASE` path (`SPEC-5.6.4`) and for a clone that still hits `55006` from a source
  outside this lock's reach (another process), since the lock only arbitrates this process's own clones.

- **SPEC-5.6.12**: A clone failure in `clone_fixture_database` or a connect failure in `pool_on_database` MUST panic
  with a message that states what the Postgres server was doing: `max_connections`, the `pg_stat_activity` backend
  count grouped by `datname` and `state`, how long the fixture waited for the `SPEC-5.6.11` clone lock, and how long
  the failed step itself ran, read over a fresh maintenance connection taken only after the failure. The snapshot is
  appended to the original error, never a replacement for it; if the snapshot query itself fails (for example the
  maintenance connection is also exhausted), that failure is appended as text instead. Without this, a stall like
  run #1194's reports only that the fixture timed out, not what the server was doing at the time.

### 5.7 State store overview and on-disk layout

- **SPEC-5.7.1**: State store: SQLite (default, `<data dir>/state.db`, WAL mode, busy timeout 5 seconds) or PostgreSQL. Migrations live in
  `migrations/sqlite` (chain) and `migrations/postgres` (squashed chain) and run at open. A test asserts both sets end on the
  same schema. Pool: 16 connections, 30-second acquire timeout. Timestamps are RFC 3339 text.

  | Table                                                | Purpose and key columns                                                                                                                                                                                                                 |
  | ---------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `actions`                                            | Action index: `name` (PK), `file_path`, `yaml_sha256`, `enabled`, `schedule_kind`, `schedule_spec`, `parse_error`, `max_parallel`                                                                                                       |
  | `runs`                                               | One row per run: `id`, `action_name`, `started_at`, `ended_at`, `exit_code`, `jobs_processed`, `triggered_by`, `current_job_key`, `stage`, `job_links`                                                                                  |
  | `job_outcomes`                                       | Per-attempt result: `run_id` (FK, cascade), `job_key`, `attempt`, `ok`, `claude_ran`, `claude_ok`, `claude_cost_usd`, `attempt_counted`, `summary`, `stream_log_path`, `duration_ms`, `timed_out`                                       |
  | `run_inflight_jobs`                                  | In-flight jobs: PK (`run_id`, `job_key`), `concurrency_key`                                                                                                                                                                             |
  | `run_events`                                         | Diagnostics: `run_id`, `action_name`, `ts`, `level`, `context`, `message`                                                                                                                                                               |
  | `attempt_counters`                                   | PK (`action_name`, `job_key`), `count`, `last_at`                                                                                                                                                                                       |
  | `daily_ledger`                                       | PK (`action_name`, `date`), `run_count`, `cost_usd`                                                                                                                                                                                     |
  | `paused_actions`, `global_pause`                     | Pause state (`global_pause` is a single row, `id = 1`)                                                                                                                                                                                  |
  | `dependency_gate`                                    | PK (`action_name`, `job_key`), `blocked_until`, `signature`, `blocked_since`                                                                                                                                                            |
  | `settings`                                           | `key` (PK) to JSON `value`                                                                                                                                                                                                              |
  | `secrets`                                            | `name` (unique), age `ciphertext`, `created_at`, `last_used_at`                                                                                                                                                                         |
  | `api_keys`                                           | Generated peer API keys (`SPEC-4.3.20` through `SPEC-4.3.24`): `name` (unique), `key_hash` (unique, SHA-256 hex of the plaintext), `created_at`, `last_used_at`                                                                         |
  | `ci_failures`, `ci_failure_tests`, `ci_failure_runs` | Failure store: repo, workflow, job, `infra_kind`, `issue_key`, `state`; unique (`failure_id`, `test_id`); run index, commit, branch, PR number                                                                                          |
  | `agent_pull_requests`                                | Recorded agent PRs: unique (`host`, `repo`, `pr_number`), `issue_key`, `head_branch`, `fix_attempts`, `state`, `salvaged`, `ready`, `failed`                                                                                            |
  | `claude_invocations`                                 | Per-invocation cost, token and rate-limit utilization record                                                                                                                                                                            |
  | `attempt_steps`                                      | Timed steps of an attempt (`SPEC-3.14.1` through `SPEC-3.14.9`): `run_id`, `job_key`, `attempt`, `seq`, `stage`, `kind`, `label`, `started_at`, `ended_at`, `ok`, `detail`; `job_outcomes` gains `stage` and `outcome`                  |
  | `run_summaries`                                      | Peered-instance run highlights (`SPEC-3.17.10`): `run_uuid` (PK), `instance_id`, `seq`, `action_name`, `job_key`, `attempt`, `outcome`, `ok`, `started_at`, `ended_at`, `duration_ms`, `cost_usd`, `timed_out`; own and replicated rows |
  | `peer_cursors`                                       | PK `peer_instance_id`: `after_seq`, `last_success_at`, `last_error`                                                                                                                                                                     |
  | `peer_claims`                                        | Webhook event claims (`SPEC-3.17.8`): `event_key` (PK), `holder_id`, `holder_load`, `claimed_at`                                                                                                                                        |
  | `peer_work_events`                                   | Peer lifecycle notices (`SPEC-3.17.21`): PK (`instance_id`, `run_id`, `event`), `key`, `pr_number`, `at`, `received_at`                                                                                                                 |
  | `web_accounts`                                       | `username`, unique `username_key`, argon2 `password_hash`, `session_key`, TOTP secret (encrypted), `totp_enrolled_at`, `totp_last_step`, `created_by`                                                                                   |
  | `web_account_recovery_codes`                         | Hashed one-time recovery codes per account                                                                                                                                                                                              |
  | `web_invites`                                        | `token_hash` (unique), `created_by`, `expires_at`, `used_at`, `email`                                                                                                                                                                   |
  | `web_admin`, `web_admin_recovery_codes`              | Legacy single-admin tables, copied into `web_accounts` by migration                                                                                                                                                                     |

- **SPEC-5.7.2**: Settings keys: `config.mint`, `config.webhook`, `config.webhook_comment`, `config.log_filter`, `config.workdir_gc`,
  `config.stream_log_gc`, `config.preferences`, `config.concurrency`, `config.db_retention`, `config.docker_gc`,
  `config.claude`, `config.auth`, `config.peers`. The key `instance.id` holds the instance UUID (`SPEC-3.17.3`).

- **SPEC-5.7.3**: On-disk layout: `<config dir>` (`config.toml`, `actions/`, `secrets.key`, MCP key files), `<data dir>` (`state.db`,
  `workdirs/<action>/<key>`, `mcp-web.db`), `<state dir>` (`logs/`, `snippets/`, `webhook-logs/`), `<runtime dir>`
  (pidfile, `daemon.sock`).

## 6. Configuration

### 6.1 Environment variables

| Variable                                                                                                                                | Purpose                                                                                                                        |
| --------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `CLAUDE_RUN_CONFIG_DIR`, `CLAUDE_RUN_DATA_DIR`, `CLAUDE_RUN_STATE_DIR`, `CLAUDE_RUN_RUNTIME_DIR`                                        | Override the four directories (defaults: XDG config, data, state, runtime under `claude-run/`)                                 |
| `CLAUDE_RUN_ACTIONS_DIR`                                                                                                                | Actions directory override                                                                                                     |
| `CLAUDE_RUN_WORKDIR_BASE`                                                                                                               | Workdir base when the action sets none                                                                                         |
| `CLAUDE_RUN_LOG`                                                                                                                        | Tracing filter; wins over `[daemon].log_filter`                                                                                |
| `CLAUDE_RUN_DATABASE_URL_FILE`, `CLAUDE_RUN_DATABASE_URL`                                                                               | Database URL (file form wins, then variable, then `[database] url`)                                                            |
| `CLAUDE_RUN_SECRETS_KEY_FILE`                                                                                                           | Path of the age key (default `<config dir>/secrets.key`)                                                                       |
| `CLAUDE_RUN_PUBLIC_URL`                                                                                                                 | Externally reachable base URL for invite links and run-link footers (absolute http or https)                                   |
| `CLAUDE_RUN_SMTP_HOST`, `_PORT`, `_ENCRYPTION` (`starttls` default, `tls`, `none`), `_USERNAME`, `_PASSWORD_FILE`, `_PASSWORD`, `_FROM` | SMTP for emailed invites; configured only when host, from and public URL are all set; a username without a password is refused |
| `CLAUDE_RUN_TEST_DATABASE_URL`                                                                                                          | Test-only: run the suite against PostgreSQL                                                                                    |
| `CLAUDE_RUN_GIT_USERNAME`, `CLAUDE_RUN_GIT_PASSWORD`                                                                                    | Set by the runner on its own git child processes for an inline credential helper; not operator settings                        |
| `CLAUDE_RUN_GIT_SHA`, `CLAUDE_RUN_BUILD_DATE`                                                                                           | Build-time metadata                                                                                                            |

- **SPEC-6.1.1**: `~`, `$VAR` and `${VAR}` are expanded in path values.

### 6.2 `config.toml` (bootstrap, unknown keys rejected)

| Key                                                                       | Default                                            | Purpose                                                                            |
| ------------------------------------------------------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------- |
| `[web] bind` / `port`                                                     | `127.0.0.1` / `7321`                               | TCP listener                                                                       |
| `[web] auth_token_ref`                                                    | unset                                              | Secret name of the bearer token                                                    |
| `[web] require_auth_on_loopback`                                          | `false`                                            | Force auth on a loopback bind                                                      |
| `[web] auth_username`                                                     | unset                                              | Legacy form-login username (used with the token while no account exists)           |
| `[daemon] log_filter`                                                     | unset                                              | Tracing filter                                                                     |
| `[daemon] claude_config_dir`                                              | unset (`<config dir>/claude-agent-home`)           | Agent `CLAUDE_CONFIG_DIR`; see `SPEC-8.1.1` through `SPEC-8.1.3`                   |
| `[database] url`                                                          | unset (SQLite)                                     | `sqlite://`, `postgres://` or `postgresql://`; any other scheme is a startup error |
| `[webhook]`, `[mint]`                                                     | see 3.5                                            | Bootstrap copies of the DB-backed sections                                         |
| `[mcp] enabled` / `bind` / `public_url` / `admin_email` / `allowed_hosts` | `false` / `127.0.0.1:7322` / unset / unset / empty | MCP HTTP listener; `public_url` is required when enabled                           |

- **SPEC-6.2.1**: `[webhook.sources.<name>]`: `provider` (`forgejo` default, `github`), `secret_ref`, `allowed_repos` (exact `owner/repo`,
  `owner/*` or `*`; empty denies all), `rate_limit_per_min`, `log_token_ref`, `write_token_ref`. Enabling the listener
  requires `secret_ref` and `write_token_ref` on every source.

### 6.3 DB-backed settings sections

- **SPEC-6.3.1**: Edited on the Settings page or through `PUT /api/settings/{section}`; changes apply without restart. Fields not listed in
  3.x: `webhook.analysis_timeout_secs` (600), `webhook.analysis_concurrency` (2); `concurrency.max_parallel_global` (0 =
  largest enabled action cap); `concurrency.stuck_working_sweep` (default `true`; `false` disables the `SPEC-3.12.1` through `SPEC-3.12.10` item
  2 reconcile sweep); `preferences` (`locale`, `timezone`, `datetime_format`); `claude` (`model`, `effort`,
  `autocompact`); `cargo_cache` (`enabled`, `max_bytes_per_repo`, 3.10); `docker_gc.max_bytes` (250 GB, 3.11); `auth` (service base URLs, secret names, git author name and email); `peers` (3.17). `webhook_comment.sources.<name>`
  adds `allowed_permissions`, `max_files`, `max_lines`, `bot_author`, `bot_email`, `skip_marker`.

- **SPEC-6.3.2**: Each section is one JSON document keyed `config.<section>` in the `settings` table (5.2); the serde struct in
  `src/config.rs` IS the schema, so saving a section runs the identical `deny_unknown_fields` validation the
  `config.toml` parser uses, and the web Settings page and the `/api/settings/<section>` JSON endpoints share this
  one path. `Section` (`src/settings.rs`) enumerates the thirteen sections (`Section::ALL`) and maps each to its
  settings key, its URL path segment, its page title, and an "apply" badge (`next event` / `live` / `next tick` /
  `next sweep` / `next invocation`) describing when a save takes effect; a section-specific `validate_*` function
  rejects a value the serde schema alone would accept but that would be unsafe to apply (for example a DB-retention
  window shorter than the longest UI report range, or a zero-second concurrency regather interval) before it is
  persisted. `EffectiveRuntime` resolves each section once at bootstrap for `LiveSettings::new`: the DB document when
  present, else the parsed `config.toml` value for a section still eligible to live there, else the built-in default;
  a section that was always DB-only (never a `config.toml` key) has no file fallback.

### 6.4 Live settings apply

- **SPEC-6.4.1**: `LiveSettings` holds the runtime copy of every DB-backed section behind `Arc<RwLock<..>>` handles shared with the
  webhook listener, the comment-webhook listener, the mint context, the GC sweepers, the scheduler and
  `ClaudeInvoker`, so a save through the Settings page or the JSON API applies without a daemon restart: the log
  filter swaps through the `tracing` reload handle (unless `CLAUDE_RUN_LOG` is set, which always wins, or no handle is
  available), the webhook and comment-webhook source maps and their per-source rate limiters are rebuilt together with
  the config they gate, and every GC sweeper and the scheduler read the live handle on their own next tick. The
  `claude` section's handle is a plain `std::sync::RwLock` rather than the tokio one every other section uses, because
  its reader (`ClaudeInvoker::invoke`) is synchronous and cannot await. `replay_window_secs` (part of `webhook`) is the
  one documented exception: it applies on restart only, since the webhook replay store is constructed once at serve
  start. `LiveSettings::detached` builds a standalone instance with built-in defaults and no live log-filter hook, for
  tests and any context without a daemon.

### 6.5 Config-file to DB one-time import

- **SPEC-6.5.1**: At serve start, `migrate_config_file` parses `config.toml` raw and, for each section that was MOVED out of the file
  (`[mint]`, `[webhook]`, `[daemon].log_filter`; bootstrap keys like `[web]` and `[daemon]`'s binary overrides are
  ignored here) and is still present in it, either imports that section into the DB when the DB does not yet hold it,
  or refuses to start naming the section when the DB already holds it: that is the breaking-migration signal that
  prevents two sources of truth for the same setting once an operator has saved it through the Settings page. A
  missing `config.toml`, or one with none of the three moved sections, is a clean no-op. A section born DB-only (never
  a `config.toml` key, for example `webhook_comment` or `docker_gc`) has no import path at all.

### 6.6 Throwaway test Postgres

- **SPEC-6.6.1**: `claude-run test-postgres [--image <ref>] [--init-sql <file>]... [--network <name>] -- <command> [args...]` starts a private,
  non-durable PostgreSQL container in the Docker-in-Docker sidecar, runs `<command>` against it with `DATABASE_URL`,
  `CLAUDE_RUN_TEST_DATABASE_URL` and `CLAUDE_RUN_TEST_POSTGRES_CONTAINER` set, and tears the container down however
  the command ends (normal exit, command failure, `SIGINT`/`SIGTERM`, or a setup error), propagating the command's
  exit code (128 + signal if it was killed by one) and failing the run if teardown itself fails even when the command
  succeeded. It sweeps orphaned containers from earlier runs first: one labelled with this process's own pid namespace
  is an orphan when its owning pid is dead; any other (another CI job's container on the same Docker daemon, or one
  from before the namespace label) only when older than 6 hours, since its pid means nothing here. It starts the
  container with a loopback-only ephemeral published port (or, with the optional `--network`, on that Docker network
  with nothing published, reached by container name on port 5432, for a caller that is itself a container on that
  network), `--rm`, no volume (the writable layer and data directory are both discarded on teardown), its data directory
  on a tmpfs at `/var/lib/postgresql` (the parent of the data directory for PostgreSQL 18 images) sized to fit inside its
  `--memory` cap, a raised `max_connections` (the parallel fixture leg needs more than the default 100), and `fsync`,
  `full_page_writes`, `synchronous_commit` and automatic vacuuming turned off as `-c` server arguments (section 2.1 of
  the adopted PostgreSQL test profile, section 12), waits for an actual `psql`
  connection (not `pg_isready`, which can report ready during the official image's post-`initdb` restart) up to 60s,
  then opens a TCP connection to the URL's host and port from its own process for up to 20s and fails
  fast naming `--network` when it cannot (a caller in a container of its own cannot reach the Docker host's loopback),
  then verifies durability is off by reading `SHOW fsync` back, retrying for up to 20s against a
  restart-shaped connection failure. Each `--init-sql` file then runs in order with `ON_ERROR_STOP`, through the same
  retry. When `CLAUDE_RUN_STEP_SPANS_FILE` is set it appends the `postgres_start` and `postgres_healthy` steps it timed
  to that file (`SPEC-3.14.4`); a failed append is printed and never fails the run. The generated password never
  appears in a log line or an error message. CI runs its Postgres leg through it
  (`SPEC-11.1.1`).

## 7. Security

### 7.1 Secrets store and key lifecycle

- **SPEC-7.1.1**: The symmetric key is an `age` identity read from a file: `CLAUDE_RUN_SECRETS_KEY_FILE` when set, else
  `<config dir>/secrets.key`. The identity is post-quantum (`AGE-SECRET-KEY-PQ-...`); an X25519 identity
  (`AGE-SECRET-KEY-...`) is refused at start (`SPEC-7.1.9`). The key is configuration, never written beside the
  `secrets` table's ciphertext. The key line may sit anywhere on a line of the file, not only alone on one, so a
  SOPS-decrypted document or an env-style line works unmodified; blank lines and `#` comments are skipped.

- **SPEC-7.1.2**: A missing key file is generated only when the instance has nothing to lose: no key file exists yet, no legacy
  data-dir key file exists to migrate, and the `secrets` table is empty. The generated identity is post-quantum and the
  file is mode `0600`. A key file readable beyond its owner loads anyway but logs a `warn` naming the mode, since every
  process able to read it can decrypt every stored token.

- **SPEC-7.1.3**: An older key found at `<data dir>/secrets.key` is moved (not copied) to the config-dir path on first start after the
  change, so an existing deployment keeps decrypting what it already stored.

- **SPEC-7.1.4**: A missing key file with one or more rows already in `secrets` is a hard error naming every secret at risk; a
  replacement key is never generated in that case, since it would make the existing ciphertext permanently
  undecryptable while the store kept listing it as present.

- **SPEC-7.1.5**: Resolving a secret by name decrypts its ciphertext under the loaded key and bumps `last_used_at`. An unknown name or
  ciphertext that fails to decrypt under the loaded key is a closed failure, never an empty token.

- **SPEC-7.1.6**: Removed in 0.46.0 with X25519 support (`SPEC-7.1.9`).

- **SPEC-7.1.7**: Removed in 0.46.0 with X25519 support (`SPEC-7.1.9`).

- **SPEC-7.1.8**: A secret rotated before 0.46.0 can still carry its old X25519 ciphertext beside its post-quantum
  ciphertext. The old ciphertext and the old key file are never read. A separate manual action deletes the old
  ciphertext, and the Secrets page offers it only while some secret still carries old ciphertext. The runner never
  deletes the old key file; while one sits beside the active key file, the UI names its path and says it may be removed.

- **SPEC-7.1.9**: Version 0.46.0 removes X25519 support. Start fails with a hard error when the active key file holds an
  X25519 identity, naming the file, and when any secret has no post-quantum ciphertext, naming every such secret. Both
  errors point at the rotation steps in `docs/self-hosting.md`, which a 0.45.x release performs before the upgrade. With
  an X25519 active key file and an empty `secrets` table, the error says to delete the file so that a post-quantum key
  is generated (`SPEC-7.1.2`).

- **SPEC-7.1.10**: Removed in 0.46.0 with X25519 support (`SPEC-7.1.9`).

### 7.2 Per-job credential materialization

- **SPEC-7.2.1**: An action's `youtrack.token_ref` / `forgejo.token_ref` / `github.token_ref` are resolved to `ResolvedCredentials`
  together; the key file is loaded only when at least one is set, so the host-auth path (no block sets a `token_ref`)
  needs no key configured and resolves nothing. `youtrack.token_ref` additionally requires `youtrack.base_url`, needed
  to build the single-file `yt` config.

- **SPEC-7.2.2**: `JobCredentials::materialize` writes the resolved credentials into a per-job directory (mode `0700`): a two-line
  `yt-config.yml` (`url:` + `token:`, mode `0600`) pointed at by a `YOUTRACK_CLI_CONFIG` env entry for the `yt` child
  only, and/or a `forgejo-cli/keys.json` (mode `0600`) keyed by the job's resolved forge host, pointed at by an
  `XDG_DATA_HOME` env entry for the `fj` child only. A resolved `fj_token` with no host passed in (e.g. the gather step,
  which never invokes `fj`) materializes nothing for `fj`. A decrypted GitHub token is carried in memory only, never
  written to a file, so it leaves no on-disk plaintext to scrub. Dropping the guard removes the whole per-job directory,
  scoping every materialized plaintext to that job's lifetime; concurrent jobs each get their own directory and never
  share a credential file.

- **SPEC-7.2.3**: The `fj` host entry written for a per-job or daemon-service credential clones the operator's own key-store entry
  for that host when one exists, keeping every non-token field (`type`, `name`, and any future addition) verbatim and
  substituting only the token, so claude-run never re-derives `fj`'s store schema by hand; with no operator entry for
  that host it synthesizes a complete `{type: "Application", name: "claude-run", token}` entry, since `fj` requires
  `type` and `name` and rejects a token-only entry. The operator's own token for that host, if any, is never carried
  into the per-job or service store.

- **SPEC-7.2.4**: A throwaway single-host `fj` key store (used for a decrypted `log_token_ref` around one `fj actions logs` call) lives
  under its own temp `XDG_DATA_HOME` directory and is removed when its guard drops, so that credential's plaintext
  lifetime is scoped to the one call that needs it.

### 7.3 Daemon service logins

- **SPEC-7.3.1**: At serve start the daemon materializes its own logins to Claude, YouTrack, Forgejo and GitHub from the `auth`
  settings document: for each of `anthropic_key_ref` / `youtrack_token_ref` (with `youtrack_base_url`) /
  `forgejo_token_ref` (with `forgejo_host`) / `github_token_ref` (with `github_host`) that is fully configured, the
  named secret is resolved and the credential materialized; a secret that fails to resolve, or resolves to an empty
  value, is a `warn` naming it, and every other configured credential is still materialized. With none of the four
  configured, every file this step would otherwise touch is left alone, so a login entered by hand inside the
  container is never clobbered.

- **SPEC-7.3.2**: The git commit identity (`git_author_name` / `git_author_email`) is the one credential written unconditionally,
  defaulted to `claude-run` / `claude-run@a8n.run` when unset, so a fresh deployment with nothing configured in
  Settings -> Auth still has a working commit identity with no exec step. With a Forgejo host configured, the same
  write adds a `credential "https://<host>"` stanza naming `fj auth git-credential` as the helper, scoped to that host
  only; a host value that could close the quoted config subsection or start a new config line (whitespace, control
  characters, `"`, `\`, `[`, `]`) is refused rather than written.

- **SPEC-7.3.3**: The materialized destinations are fixed paths under the config dir (the single-file `yt` config, `gh`'s own config
  dir, the git identity config) so `YOUTRACK_CLI_CONFIG`, `GH_CONFIG_DIR` and `GIT_CONFIG_GLOBAL` can be exported once
  at serve start, before any child is spawned, and a credential saved later in the web UI needs no restart to reach the
  next child.

- **SPEC-7.3.4**: `gh auth login --hostname <host> --with-token --git-protocol https --insecure-storage` receives the token on stdin
  from a throwaway `0600` file passed by explicit shell redirection (never a bare pipe, and never an argv value, which
  would leak it into `ps`), under a `30s` timeout. A failing login's error carries the exit code and `gh`'s stderr with
  the token redacted, so it never reaches a log line or a rendered page.

### 7.4 Claude login status probe

- **SPEC-7.4.1**: `claude auth status --json` runs under the agent's own `CLAUDE_CONFIG_DIR` (plus `ANTHROPIC_API_KEY` when one is
  stored) with a `30s` wall-clock timeout. Only `{"loggedIn": true}` and `{"loggedIn": false}` are decisive outcomes; a
  spawn failure, a timeout, or output that does not parse as that shape is a third, indeterminate outcome that must
  never be collapsed into either decided answer, so a transient probe failure never flips readiness in either
  direction.

- **SPEC-7.4.2**: Each probe outcome (`loggedIn` true, `loggedIn` false, indeterminate) is logged at `info` when it differs from the
  previous one, naming the outcome and the credential source in use (`SPEC-3.7.5`). Whenever a probe reports
  `loggedIn: false`, and whenever the gate trips `login_required` (`SPEC-3.2.8`), one `warn` line records the state of
  `.credentials.json` in the agent config dir: whether it exists, its modification time, `claudeAiOauth.expiresAt` and
  `refreshTokenExpiresAt` as UTC times, whether `expiresAt` is zero, and each `.credentials.json.tmp.*` sibling newer
  than it (path, modification time, size). A file that cannot be read or parsed is an `error` naming the path and the
  cause. A `.credentials.json.tmp.*` sibling newer than `.credentials.json` is also a `warn` on every probe, once for
  each distinct set of such files. No log line carries a token or any credential field other than the two expiry times.

### 7.5 Interactive Claude sign-in broker

- **SPEC-7.5.1**: Starting a broker-driven `claude auth login` replaces any session already in flight (an operator pressing the button
  again means the old authorize URL is stale) and spawns the child with piped stdio under the agent's
  `CLAUDE_CONFIG_DIR`. The child must print its authorize URL within `30s` or it is killed and the attempt fails; once
  started, its combined output is drained continuously so the pipe never fills and blocks the child.

- **SPEC-7.5.2**: Submitting a code writes it to the child's stdin. The child exiting `0` is `LoggedIn`. The CLI answering a code it
  rejects without exiting is a `Retry` carrying the CLI's own stderr wording, and the broker keeps the session so the
  operator can paste another code into the same child, which still holds the PKCE verifier the first code was redeemed
  against. Any I/O failure writing or flushing the code, or a wait error, terminates the session rather than leaving a
  half-dead child. Submitting with no session in flight is an error, not a silent no-op. A session that waits longer
  than 15 minutes between requests is dropped the next time it is viewed.

- **SPEC-7.5.3**: An operator can also abandon an in-flight session explicitly, killing its child immediately rather than waiting for
  the staleness drop above; this is the manual counterpart to the automatic drop, triggered from the Settings Auth
  card.

- **SPEC-7.5.4**: How long the broker waits for the child to exit or answer after a code is submitted (`SPEC-7.5.2`) is
  `45s` by default and is set with the environment variable `CLAUDE_RUN_LOGIN_CODE_TIMEOUT_SECONDS`, a whole number of
  seconds from `1` to `900`. The variable is read once, when the daemon starts. A value that is not a whole number in
  that range makes startup fail with an error naming the variable and the offending value; it is never replaced by the
  default. The timeout error shown to the operator states the number of seconds that was in force. The `30s` wait for
  the authorize URL (`SPEC-7.5.1`) is not configurable.

- **SPEC-7.5.5**: A child exiting `0` is `LoggedIn` only after the broker has read `.credentials.json` in the agent config dir and
  found a `claudeAiOauth` entry whose `expiresAt` is a time in the future. A missing file, a file that does not parse,
  an `expiresAt` of zero or in the past, or a `.credentials.json.tmp.*` sibling in the same directory that is newer than
  `.credentials.json` ends the session as `Failed`, not `LoggedIn`: the login-required gate is not cleared, the card
  tells the operator what was observed, and an `error` line names the path, the observed values and each such sibling
  (path, modification time, size). A verified sign-in logs one `info` line with the `expiresAt` time. The broker never
  renames, copies or deletes a credential file to repair it. No log line, page or error carries a token or any
  credential field other than the two expiry times.

### 7.6 TCP surface authentication

- **SPEC-7.6.1**: TCP surface authentication is required for any non-loopback bind, or for a loopback bind with `require_auth_on_loopback`
  set; a loopback bind with the flag unset serves unauthenticated, as before. An unparseable, non-`localhost` bind value
  is treated as non-loopback, so the check fails safe (requires auth) rather than open.

- **SPEC-7.6.2**: Credentials: `Authorization: Bearer <token>` (constant-time compare, scheme match case-insensitive per RFC 7235)
  naming the secret `auth_token_ref`, or the session cookie (7.8). A configured `auth_token_ref` that fails to resolve
  (no key file, unknown secret, empty value) is a warning, not a fatal startup error: bearer auth is then unavailable
  for the run, but the browser login or first-run setup still gets the operator in.

- **SPEC-7.6.3**: The legacy pair `auth_username` plus the `auth_token_ref` plaintext authenticates the login form only while no DB
  account exists; once any account exists, only a DB account (7.9) can sign in through the form. The legacy pair's
  session is signed with the bearer token as its HMAC key under the sentinel account id `0`; every other session signs
  with that account's own rotating `session_key`, so rotating either invalidates exactly the sessions it signed.

- **SPEC-7.6.4**: `/api/peer/*` (`SPEC-3.17.5`) is never exempt and never served unauthenticated, including on a loopback bind
  with `require_auth_on_loopback` unset; it is not mounted at all while peering is disabled. Its own gate accepts
  either the `auth_token_ref` bearer above or a generated API key (`SPEC-4.3.20` through `SPEC-4.3.24`): a presented bearer that matches
  neither is `401`; a database error while checking the generated key answers `500`, never `401`, since a store
  outage must never read as "wrong credential". This gate is independent of the web/`/api/*` gate above, which
  exempts the `/api/peer/` prefix so the two never both apply, so a generated API key authenticates `/api/peer/*` only
  and is rejected everywhere else.

- **SPEC-7.6.5**: `/webhooks/`, `/api/peer/*`, `/login`, `/login/2fa`, `/logout`, `/setup`, `/invite/*`, `/static/favicon.ico`,
  `/static/apple-touch-icon.png` and `/static/brand-mark.png` are exempt from this gate: webhooks authenticate by HMAC
  (4.4) and cannot carry a bearer header, `/api/peer/*` authenticates through its own gate above (which this gate cannot
  evaluate, since it never reads generated keys), the auth routes themselves must stay reachable unauthenticated or there is no
  way to obtain a credential, and the three icon assets carry no instance data and are linked from every page head
  including `/login` and `/setup`. `/account/2fa/setup` still requires a valid credential; it is exempt only from the
  enrollment check in 7.10, not from this gate.

- **SPEC-7.6.6**: A signed-out browser GET of `/` and of `/static/mascot.png` is the one other exception, and only where a browser
  login exists (7.16).

### 7.7 Unconfigured instance

- **SPEC-7.7.1**: With no credential and no account at all, a browser GET that accepts `text/html` is redirected to `/setup`; every
  other request is refused with 503 naming the state (`claude-run has no account yet`). The surface is never served
  unauthenticated by falling through to the protected routes.

- **SPEC-7.7.2**: `/setup` is a dead end once any account exists: a further GET or POST redirects to `/login` instead of minting a
  second account, so setup runs exactly once and only an accepted invite (7.11) can add another account.

### 7.8 Session and pending-2FA cookies

- **SPEC-7.8.1**: The session cookie (`claude_run_session`) carries plaintext claims `"<account id>.<expiry>.<hmac>"`, set HttpOnly,
  Secure, SameSite=Lax, scoped to `/`, with a 12-hour TTL, HMAC-SHA256-signed with the key named in 7.6. An expired
  cookie, or one whose recomputed signature does not match, is rejected.

- **SPEC-7.8.2**: The pending-2FA cookie proves a password check already passed and a second factor is still owed: the same claim
  shape plus a wrong-attempt counter, a 5-minute TTL, and a cap of 5 wrong codes before the cookie is discarded and the
  operator is sent back to `/login` to start over.

### 7.9 Accounts

- **SPEC-7.9.1**: Any number of accounts live in `web_accounts`, each with its own argon2id password hash and its own rotating
  `session_key`; there are no roles yet, so every account has full rights.

- **SPEC-7.9.2**: Username lookup and the uniqueness check are case-insensitive. Creating or accepting an invite refuses an empty
  username, a password under `MIN_PASSWORD_LEN` (12) characters, or a username already in use, each surfaced as a
  visible reason rather than a generic failure, and writes nothing on refusal.

- **SPEC-7.9.3**: Removing an account is refused for the last remaining account and for removing one's own account, both as visible
  errors rather than a silent no-op; a successful removal also deletes that account's recovery codes.

- **SPEC-7.9.4**: Changing a password rotates the session key with it, signing every existing browser session for that account out
  immediately.

### 7.10 TOTP enrollment and login

- **SPEC-7.10.1**: TOTP enrollment is mandatory: an authenticated but unenrolled session may reach only `/account/2fa/setup` and
  `/static/*`; every other route refuses it (a browser GET is redirected to the enrollment page, anything else gets a
  plain refusal), so no other page loads until enrollment is confirmed.

- **SPEC-7.10.2**: Enrollment: beginning (or restarting) it generates a fresh RFC 6238 secret, stores it encrypted but unconfirmed, and
  returns the `otpauth://` URI and its rendered QR code; reloading before confirmation just replaces the pending
  secret. Confirming it with a valid current code marks the account enrolled and mints `RECOVERY_CODE_COUNT` (10)
  single-use recovery codes, rendered once and never stored in the clear.

- **SPEC-7.10.3**: Login-time verification accepts the current or an adjacent TOTP time step, or an unused recovery code (consumed on
  success); the same TOTP step is never accepted twice (replay refused). A wrong code bumps the pending cookie's
  attempt counter (7.8); a corrupt stored secret is a surfaced error, never silently treated as "not enrolled" or as a
  wrong code.

- **SPEC-7.10.4**: `access reset-2fa` clears enrollment and every recovery code and rotates the session key, forcing re-enrollment and
  signing out every existing session for that account.

### 7.11 Invites and email

- **SPEC-7.11.1**: An invite is a single-use token in `web_invites`, stored only as a hash, minted by a signed-in account and expiring
  `INVITE_TTL_HOURS` (72) hours after creation. Accepting it creates the account and marks the invite used inside one
  transaction, so a race between two acceptances of the same token can create at most one account; a used, expired or
  unknown token resolves to nothing.

- **SPEC-7.11.2**: With no email address given, the invite link is shown once in the accounts UI. With an address, the link is emailed
  instead through `src/mailer.rs`, built from `CLAUDE_RUN_PUBLIC_URL` rather than any request's `Host`
  header, and not displayed, unless the send fails, in which case the invite is kept (not discarded) and the link is
  shown once as a fallback. The emailed body never carries the SMTP credential.

- **SPEC-7.11.3**: Sending by email requires SMTP to be configured: `CLAUDE_RUN_SMTP_HOST`, `_FROM` and `CLAUDE_RUN_PUBLIC_URL` must all
  be set, and a `_USERNAME` without a password is refused; the transport is built fresh from the process
  environment on every send, never from a Settings-page form, so a changed environment applies on the next daemon
  restart, not live. An invalid recipient address is refused with 400 and mints no invite; an unconfigured SMTP
  environment is refused with 400 naming the missing variables rather than silently falling back to the link-only
  flow.

### 7.12 Webhook hardening

- **SPEC-7.12.1**: Webhook hardening: per-source HMAC secret, rate limit before crypto, shared replay store, repository allow-list that
  denies by default, and a comment-command permission check plus decision-gate caps.

### 7.13 CI log and run-summary rendering

- **SPEC-7.13.1**: Logs fetched from CI are redacted before storage or attachment. Run summaries rendered in the UI are Markdown with raw
  HTML demoted to text.

### 7.14 Unix-socket API

- **SPEC-7.14.1**: The unix-socket API has no authentication and is disabled by `--no-socket` in the container image. The peer API
  (`SPEC-3.17.5`) is never served on it.

### 7.15 Agent write boundary

- **SPEC-7.15.1**: The agent may mutate only through the bounded tracker writes the prompt permits; the runner owns the `AI Agent` field
  and every write to the triggering issue except comments.

### 7.16 Signed-out landing page

- **SPEC-7.16.1**: Where the gate would redirect a signed-out browser to `/login`, a GET of `/` that accepts `text/html` is answered
  `200` with the landing page instead, and a GET of `/static/mascot.png` is served. Every other path, `/api/`
  included, keeps its 7.6 behaviour (a browser is redirected to `/login`, anything else is refused with 401), and so
  does a request to `/` that is not a GET or does not accept `text/html`.

- **SPEC-7.16.2**: The page is static: it describes claude-run, shows Clarence (the mascot) and links Sign in (`/login`) and the
  documentation (the `repository` URL from the package metadata), and carries no instance data (no action names, runs,
  status or version). It needs no JavaScript.

- **SPEC-7.16.3**: A signed-in request to `/` is the dashboard, unchanged. An unconfigured instance (7.7) never shows the page: it still
  serves only `/setup`. A gate built with a bearer token and no browser login at all (no `auth_username` and no account
  store; the daemon always attaches the account store, so this is a library-level gate) offers no Sign in, so it shows
  no landing page and keeps answering 401. A loopback bind with no gate (7.6) has no signed-out state, so `/` is the dashboard.

## 8. Integrations and dependencies

### 8.1 Agent config dir isolation

- **SPEC-8.1.1**: Every spawned `claude` child, scheduled or interactive, runs with `CLAUDE_CONFIG_DIR` pointed at a dedicated agent
  config dir: the configured `[daemon].claude_config_dir` (`~`/`$VAR` expanded) when set, else
  `<config dir>/claude-agent-home`. `HOME` stays inherited so git and ssh keep working; only the user-level
  `CLAUDE.md`, `.credentials.json` and `settings.json` are relocated, and (unlike `--bare`) MCP servers, hooks and
  skills stay enabled.

- **SPEC-8.1.2**: The dir is seeded before any `claude` child is spawned. `<dir>/CLAUDE.md` is overwritten on every start from the
  binary's embedded copy of `deploy/bot-CLAUDE.md`, so a bot-file update ships with the binary with no separate sync
  step.

- **SPEC-8.1.3**: On Linux, `<dir>/.credentials.json` is symlinked to `$HOME/.claude/.credentials.json` when that host file exists, so
  an OAuth refresh the child writes persists back to the shared host login instead of silently diverging in a copy.
  Three cases leave the agent dir's credentials file untouched, none of them an error: no host credentials file at
  all (logged as a `warn`, since the agent then has no credential until one is supplied), a real (non-symlink) file
  already present in the agent dir (logged as a `warn`, since it is left in place rather than replaced), and an agent
  config dir that resolves (after symlinks) to the same directory as `$HOME/.claude` (nothing to report; source and
  target are one path). On macOS this step does not run; credentials live in the Keychain instead.

### 8.2 Provider abstraction and backend resolution

- **SPEC-8.2.1**: Two traits capture every operation a native handler needs: `IssueTracker` (list queued issues, read/write a custom
  field, set state/assignee, comment, inspect, resolve/map VCS, create/attach/link/tag an issue, verify auth, run a
  bounded query, read a project) and `Forge` (open or adopt a PR, mark it ready, refresh its text, checkpoint-push,
  resolve a clone URL, probe repo access, read identity/permission/CI state/mergeability, comment on a PR or issue,
  merge or update a PR branch, add labels). A `Backend` is both at once.

- **SPEC-8.2.2**: `resolve`/`resolve_runner` walk an ordered `BackendKind` priority list and return the first backend whose `probe()`
  succeeds, erroring with every attempt's own failure when none is usable. The YouTrack/Forgejo path is `[Cli]`
  (CLI-first, CLI-only for this phase); the GitHub `Forge` prefers the hosted MCP endpoint, falling back to the `gh`
  CLI (`[Mcp, Gh]`).

- **SPEC-8.2.3**: `CliBackend` implements both traits over `yt`/`fj`; `GithubForge` implements `Forge` (and the subset of
  `IssueTracker` that makes sense, each method erroring "not supported") over `gh`/MCP/git. A job whose repository
  host is `github.com` or listed in `github.hosts` uses `GithubForge`; any other host uses `CliBackend` (also see
  SPEC-3.3.8 through SPEC-3.3.19's Targets bullet).

- **SPEC-8.2.4**: A CI-failure webhook read (log fetch, run list/timing, workflow file) routes per-call by host (`github.com` or a
  configured host uses the `gh`-backed reader, everything else the `fj`-backed one), not by a per-source config
  lookup, so one reader pair serves every configured repository (see SPEC-3.5.1 through SPEC-3.5.18).

### 8.3 Audited tracker writes

- **SPEC-8.3.1**: Every YouTrack write a run makes goes through one run-scoped wrapper, `AuditedTracker`, built from an
  `IssueWriteAudit` and wrapped around whichever `IssueTracker` the run resolved (see
  [convention](conventions/actions.md#audited-youtrack-writes-claude-234)).

- **SPEC-8.3.2**: `create_issue` spends one slot of a per-run ceiling (`limits.max_issues_per_run`, default 25) BEFORE the tracker is
  invoked, and refuses with a typed error past the ceiling; a claimed slot is never released, even when the create
  itself then fails. Reaching the ceiling logs a `warn` and leaves an operator-visible notice the caller persists as
  a `run_events` row, so a truncated filing run never reads as clean.

- **SPEC-8.3.3**: Every create and every update is journaled with the run id (or "none" outside a run) and the issue key, win or
  lose, so an unexpected issue resolves to a run in one query. Reads pass straight through uncounted and unlogged.

- **SPEC-8.3.4**: The ledger is per RUN, not per backend: several backends serving one run (the youtrack action builds one per job)
  count against a single shared ceiling. `IssueTracker` exposes no delete, so no write path through this wrapper can
  issue one.

### 8.4 Forge and tracker read retries; writes never retry

- **SPEC-8.4.1**: Every read-only forge/tracker call (`fj`'s `repo view`/`pr search`/`pr status`/`whoami`/`repo collaborator
  ... permission` and the CI-failure log/run/file reads; `gh`'s equivalents) is retried up to four attempts total on
  a non-zero exit, never by classifying `stderr` wording, and never on a spawn failure (the binary is simply absent).
  The schedule is `[0s, 2s, 5s]` between attempts 2-4 (worst case 7s added delay); a failed non-final attempt logs a
  `warn` naming the command, attempt number and a redacted stderr tail, a recovery logs `info`, and a call that fails
  every attempt returns the last attempt's error unchanged.

- **SPEC-8.4.2**: Every forge WRITE (`pr create`, `pr merge`, `pr update`, PR/issue comments, label edits) is excluded on purpose:
  retrying a write risks a duplicate comment, PR, merge or branch update. The one deliberate exception is the git
  `push` network call (SPEC-8.5.1 through SPEC-8.5.3), which is idempotent in a way an `fj`/`gh` write is not. The AGit `fj pr create -aA`
  path is excluded from every retry, since it pushes and opens a PR in one write.

- **SPEC-8.4.3**: See [convention](conventions/forge.md#read-only-fj-retries-claude-366) for the full per-call-site mapping.

### 8.5 Git network retries and per-invocation authentication

- **SPEC-8.5.1**: Every git network call the runner makes (clone, submodule update, the pinned-branch default-ref restore's
  `ls-remote`/`fetch`, a feature branch's remote-sha read/fetch/push, and the comment-webhook's push) is retried up
  to four attempts total on the same `[0s, 2s, 5s]` schedule as SPEC-8.4.1 through SPEC-8.4.3, retried only on a completed process with a
  non-zero exit. `push` is the one WRITE that retries here: pushing a fixed commit to a fixed ref is idempotent, so a
  retry landing after an earlier attempt already succeeded exits 0 ("Everything up-to-date") rather than duplicating
  anything, and no site ever adds `--force` or a force-equivalent refspec. A clone retry removes whatever a failed
  attempt left at the target directory first, since `git clone` refuses a non-empty directory.

- **SPEC-8.5.2**: Every git subprocess authenticates per invocation through an inline credential helper built from the resolved
  clone URL's userinfo (`-c credential.helper=` to clear any inherited helper, then the inline helper), never a
  token in argv or `.git/config`; a URL with no userinfo runs unauthenticated so a host-level credential helper still
  applies. A fresh clone's remote URLs (origin, every `submodule.*.url`, and each submodule's own `origin`,
  recursively) are stripped of userinfo immediately after cloning, so a token is never left sitting in a workdir's
  git config; a scrub failure fails the clone outright rather than leaving a half-scrubbed tree behind a warning.

- **SPEC-8.5.3**: A shallow clone pins `--single-branch --branch <branch>` when given; a pinned clone's missing `origin/HEAD` (and
  missing default-branch ref) is restored right after by resolving the remote's real default branch via
  `ls-remote --symref` and fetching it, never assumed, so a base-branch lookup against a pinned-branch workdir
  resolves exactly as it would against a default-branch clone.

### 8.6 Git failure reporting and secret redaction

- **SPEC-8.6.1**: A failed git subprocess reports the exit code plus a bounded, redacted tail of its stderr (the last few non-empty
  lines, skipping the `Cloning into ...` progress banner) instead of a bare exit code, so a missing credential, an
  unknown host, a deleted branch, a rejected non-fast-forward and a protected branch are told apart. A redacted,
  bounded tail of stdout is appended too, since some git subcommands write their diagnostic text there instead of
  stderr.

- **SPEC-8.6.2**: Redaction (`forge_log::redact`) masks a clone URL's userinfo verbatim (passed as a known secret) on top of a
  shape-based scan for well-known token prefixes (`ghp_`, `glpat-`, `xoxb-`, ...) and for a value following an auth
  keyword (`Bearer`/`token`/`Basic`) above a minimum length, so ordinary prose is never masked. The redacted string
  (never the raw URL) is what reaches `run_events` and, from there, a YouTrack comment.

- **SPEC-8.6.3**: The same `redact` function serves the CI-failure log fetch (SPEC-3.5.1 through SPEC-3.5.18) and every git-failure path here, so a secret
  pattern recognized in one place is masked in both.

- **SPEC-8.6.4**: Before the byte/line bound is applied, `append_stdout_tail` strips ANSI/terminal escape sequences (CSI, OSC, and
  other `ESC`-introduced sequences) and every control character except newline and tab from both stdout and stderr,
  so a colorized or cursor-moving tool's raw bytes never reach a comment or the stored run record.

- **SPEC-8.6.5**: Every comment builder that embeds `append_stdout_tail`-derived or otherwise untrusted command-error text wraps it
  in a fenced Markdown code block (`provider::fenced_block`) whose backtick-fence length exceeds any backtick run
  already present in that text, so the text can never prematurely close the fence.

### 8.7 PR subject and body integrity

- **SPEC-8.7.1**: `validate_pr_subject` rejects an empty subject or one starting with `#` (a template heading like `## Summary`, or
  a bare issue reference, mistaken for the commit's one-line subject) before every push or PR-create call on every
  path (branch, AGit, GitHub), naming the branch and the offending subject; a bad tip therefore opens no PR at all.

- **SPEC-8.7.2**: `validate_pr_body` rejects a commit body that has a line anywhere that is only `Closes`, `Fixes`,
  `Resolves` or `Refs` (any case), or that starts with one of those words, and a bare `#KEY-N` line anywhere except
  the last block. A body that carries an issue-reference block must have it as its last block (after dropping trailing
  blank lines and trailer lines such as `Co-Authored-By:`), made up only of bare `#KEY-N` lines. A body with no
  issue-reference block is valid, and the validator never requires one. It runs at the same call sites as
  `validate_pr_subject`, naming the offending line.

- **SPEC-8.7.3**: A commit body intended as a PR description is reflowed before it is used as one: a hard-wrapped paragraph is
  rejoined onto one line (preserving fenced code blocks, headings, list items, block quotes and trailer lines as
  their own lines), mirroring the join the runner's own posting path performs, so a PR body built from a commit
  written with hard line breaks reads the same as one written as single long lines.

- **SPEC-8.7.4**: `refresh_pr_text` re-derives a PR's title and body from its branch's current tip (running the same subject and
  body validation first) and overwrites the forge-side PR, used when a resumed run replaces a timeout-salvage
  placeholder with the finished tip's own text; it is a no-op on a PR that is not a draft. It also re-renders the acceptance-criteria
  checklist per SPEC-3.3.30 and re-applies SPEC-8.7.6.

- **SPEC-8.7.5**: `bare_issue_key` reads a bare `#<KEY>-N` reference out of arbitrary text, or reports none. A caller
  that gets none omits the issue key and treats the absence as valid.

- **SPEC-8.7.6**: When the action uses a tracker and the selected block has `include_system_references: true`, the
  runner ensures the PR body ends, above any trailer lines, with the bare `#KEY-N` block for every issue the run works.
  It appends the block when the tip body has none and leaves a valid block already present as is, with no duplicate.
  The built-in prompt does not ask the agent to write it. The same block ends the runner-written checkpoint and draft
  PR bodies.

### 8.8 Push comments on every PR-branch write

- **SPEC-8.8.1**: Every runner-owned write to a PR's branch (the initial push, a resumed-run push, a push onto a diverged or merged
  remote branch, a timeout-salvage push, a checkpoint push, the comment-webhook fix push, and the automerge
  behind-base branch update) posts one PR comment naming the event, the PR's resulting draft/ready
  state, the old/new SHA range, and the pushed commits' subjects (capped at 20, with the remaining count named
  beyond that), and the SPEC-3.15.1 through SPEC-3.15.8 step list. When system references are written (SPEC-3.3.29),
  the comment also names the issue key and ends with the SPEC-3.9.1 run footer; otherwise it carries neither. A write
  with no local clone to read commit subjects from (the automerge branch update) says so explicitly rather than
  omitting the line.

- **SPEC-8.8.2**: Posting is best-effort and never retried (forge writes do not retry, SPEC-8.4.1 through SPEC-8.4.3): a failed post is logged at `error`
  and returned as a line the caller folds into whichever outcome comment it already owns, never a second, separate
  comment; the push or branch update it reports on is already done and is never undone, failed, or rolled back
  because the comment failed.

### 8.9 Forge preflight access check

- **SPEC-8.9.1**: `Forge::repo_access` verifies the configured identity can read AND work with pull requests on a repository before
  any clone or Claude session is paid for, covering both capability categories the PR path needs (a repository read
  and a pull-request read) since a token scoped to only one passes a repository-only probe and then fails at the
  first PR-related call. `identity` names which account is authenticated, read-only, never returning the token.

- **SPEC-8.9.2**: A denied probe is rendered naming which call failed, the exit status, and the scope or permission grant an
  operator needs to add, distinguishing an HTTP 403 (visible but refused: a scope or unit-permission gap) from an
  HTTP 404 (not visible at all: a missing grant) from a status-less failure (most likely transient or the same gap
  as the 403 case), since `fj` and `gh` phrase these differently in their own stderr.

### 8.10 Open-PR lookup degradation

- **SPEC-8.10.1**: `create_pr` looks up an already-open PR for the branch before creating one, on both backends, so a re-queued or
  resumed run adopts the existing PR instead of a second one failing to open. A failed lookup degrades to "assume no
  open PR" (a `warn` plus an operator-visible notice) rather than discarding the run; a create then rejected because
  a PR for that head already exists retries the lookup exactly once and adopts the result, or names both the lookup
  and create failures if the retry also fails. See
  [convention](conventions/forge.md#open-pr-lookup-degradation-claude-206-claude-469).

- **SPEC-8.10.2**: A single-branch shallow clone's `remote.origin.fetch` refspec covers only the branch it was pinned to
  (SPEC-8.5.1 through SPEC-8.5.3); a divergence check that merges in the remote tip of the job's OWN feature branch therefore fetches it
  with an explicit destination tracking ref (`refs/heads/<branch>:refs/remotes/origin/<branch>`, no leading `+`,
  since the ref does not exist yet in a fresh workdir) rather than a bare `git fetch origin <branch>`, which would
  write `FETCH_HEAD` only and leave `origin/<branch>` unresolvable to the merge that follows.

### 8.11 GitHub CI-evidence: latest run per workflow, and the draft-promotion race

- **SPEC-8.11.1**: `GithubForge::pr_status` evaluates only the latest workflow run per `workflow_id` on the head SHA (highest
  `run_number`, ties broken by `created_at`); older, superseded runs of the same workflow are dropped before the
  verdict is computed, so a stale `failure` or `skipped` run a newer run of that workflow has since overtaken never
  holds the PR back. A latest run concluded `skipped` yields `pending`, not `success`: a repo whose required checks
  gate on `if: github.event.pull_request.draft == false` leaves exactly this shape (a completed, skipped run) on the
  head SHA for the whole time the PR is a draft, and GitHub's own API reports `skipped` as a non-failing conclusion,
  so counting it as passing would merge a PR whose checks never ran at all.

- **SPEC-8.11.2**: `Forge::mark_pr_ready` returns whether the PR was a draft immediately before the call. `GithubForge`'s
  implementation reads `isDraft` with `gh pr view` before calling `gh pr ready`; a failed or unparseable read is
  returned as an error naming the PR, never collapsed to "was not a draft" (a wrong `false` there is the one failure
  mode that would make a just-promoted PR look already-ready and let the race in SPEC-3.3.8 through SPEC-3.3.19 back in through the
  read side instead of the write side). `CliBackend`'s Forgejo implementation reports the same thing by whether it
  found and stripped the `WIP: ` title prefix. See `SPEC-3.3.8` through `SPEC-3.3.19` for how finalize uses this return value.

### 8.12 Integrations overview

- **SPEC-8.12.1**: Integrations by role:

  | Role             | Integration                                                                         |
  | ---------------- | ----------------------------------------------------------------------------------- |
  | Issue tracker    | YouTrack through the `yt` CLI                                                       |
  | Forge            | Forgejo through the `fj` CLI; GitHub through `gh`, git, and the GitHub MCP endpoint |
  | Agent            | Claude Code CLI `claude`                                                            |
  | Scripted actions | `nu` (default interpreter)                                                          |
  | State store      | SQLite or PostgreSQL                                                                |
  | Email            | SMTP (STARTTLS, TLS or none)                                                        |
  | Test databases   | Docker (`test-postgres` subcommand)                                                 |
  | MCP web layer    | `mcp-web` crate (accounts, OAuth 2.1)                                               |

- **SPEC-8.12.2**: Credentials for `yt`, `fj` and `gh` come from the `auth` settings (materialized into the CLIs' credential files) or an
  action's `token_ref`, which is injected per job.

## 9. Deployment and operations

### 9.1 Entrypoint and UID/GID remap

- **SPEC-9.1.1**: `oci-build/gosu-entrypoint.sh` is the shared, byte-identical entrypoint; image-specific root steps run as hooks under
  `/etc/entrypoint.d/` instead of being added to this file.

- **SPEC-9.1.2**: Started as a non-root user (for example a compose `user:` pin): the remap, hooks and chown below are all skipped. Any
  `PUID`/`PGID` given must match the uid/gid the container was actually started as, or the entrypoint refuses to start.
  Every path named in `DATA_DIRS` must already exist and be writable by that uid/gid, or the entrypoint refuses to
  start naming the unwritable path; it then execs the command directly.

- **SPEC-9.1.3**: Started as root: `PUID`/`PGID` resolve to, in order, an explicit non-zero environment value, else the owner of the
  first `DATA_DIRS` entry when that owner is not root, else 1001/1001. A non-numeric or zero `PUID`/`PGID` refuses to
  start rather than run the workload as root.

- **SPEC-9.1.4**: The resolved uid/gid is applied to the image's `APP_USER` (`usermod`/`groupmod -o`, allowing an id already present in
  the image), the root hooks under `/etc/entrypoint.d/` run in filename order and a non-zero exit from any hook aborts
  startup, then every `DATA_DIRS` entry is chowned recursively to the resolved uid/gid, skipping paths that already
  match. The command then execs under `gosu "$APP_USER" "$@"` (the user form, not `uid:gid`, so supplementary groups
  come from `/etc/group`).

- **SPEC-9.1.5**: `CLAUDE_RUN_DATA_DIR` (`/data`) is deliberately not a member of `DATA_DIRS`: it holds `workdirs/`, a tree of job git
  clones the runtime user populates itself, which a recursive chown on every boot would walk. It gets its own shallow
  chown from the `20-data-dir.sh` hook instead: the directory itself, every entry directly under it except `workdirs`
  (chowned recursively), and the `workdirs` directory entry itself (not its contents).

### 9.2 Image publish trains

- **SPEC-9.2.1**: The CI image-publish workflow resolves a single publish train from its own trigger (`oci-build/get-tags.nu`), never
  from `git describe`, because a release commit is simultaneously a push to `main` and a `v*` tag push and both workflow
  runs fire:

  - `release` train (an exact `v*` tag push): publishes only the immutable `<version>` artifact.
  - `latest` train (a push to `develop`, `SPEC-11.3.1`): publishes only the rolling `latest` artifact. A push to `main`
    resolves to no train and publishes no artifact (`SPEC-11.3.5`).
  - `dry-run` (a `workflow_dispatch`): builds and prints without mutating the registry; it resolves to the `release` train
    when given a `--simulate-tag` version to exercise, else to the `latest` train.

- **SPEC-9.2.2**: The two real trains publish disjoint tag sets, so the branch-push run and the tag-push run of the same release commit
  never write the same registry destination.

### 9.3 Image, compose and shipped actions

- **SPEC-9.3.1**: Image (`oci-build/Dockerfile`): multi-stage. The builder compiles a static musl binary with a locked dependency
  build. The runtime stage is a Linux image carrying `claude`, `yt`, `fj`, `gh`, `nu`, `just`, Docker CLI, git and Rust
  tooling, plus `gosu` and `catatonit`. Entrypoint: `catatonit -- gosu-entrypoint.sh claude-run`, default command
  `serve --no-socket`. The image starts as root and drops to uid/gid 1001 through the entrypoint.

- **SPEC-9.3.2**: The runtime stage smoke-checks the base image's toolchain at build time (a version/help invocation of every CLI the
  image is expected to carry); a base image that lost a tool fails the image build there instead of failing the first
  job that needs it.

- **SPEC-9.3.3**: `gosu` has no openSUSE Leap package: the runtime stage downloads the upstream per-architecture release binary and
  verifies it against that release's published SHA256SUMS before installing it.

- **SPEC-9.3.4**: Entrypoint hooks seed `config.toml` and the shipped action files into an empty config volume and chown the data
  directory. See 9.1 for the entrypoint's own root/non-root and UID/GID behavior.

- **SPEC-9.3.5**: Image environment: `CLAUDE_RUN_CONFIG_DIR=/config`, `CLAUDE_RUN_DATA_DIR=/data`, `CLAUDE_RUN_STATE_DIR=/state`,
  `CLAUDE_RUN_RUNTIME_DIR=/run/claude-run`, `CLAUDE_CONFIG_DIR=/config/claude-agent-home`. The agent's `CLAUDE.md` is baked
  from `deploy/bot-CLAUDE.md`.

- **SPEC-9.3.6**: Seeded container config binds the web UI to `0.0.0.0:7321`. The MCP listener is off; when enabled it binds
  `0.0.0.0:7322`.

- **SPEC-9.3.7**: `compose.yml`: the app service with three named volumes (`/config`, `/data`, `/state`), a tmpfs at `/run/claude-run`, a
  privileged Docker-in-Docker sidecar sharing the app's network namespace (daemon on `tcp://127.0.0.1:2375`, healthcheck
  `nc -z`), and an optional PostgreSQL service behind the `postgres` profile (healthcheck `pg_isready`). No host bind
  mount is used. No port is published by default.

- **SPEC-9.3.8**: `compose.yml` passes the same `RUNS_ON_*` image references the CI workflows resolve through `${{ vars.RUNS_ON_* }}`
  into the app service as environment variables, so a `claude` session the daemon spawns (running the repository's own docker checks against the Docker-in-Docker sidecar) builds against the identical images CI uses instead of a
  guessed tag.

- **SPEC-9.3.9**: The app service defines no container healthcheck. Liveness is available from `GET /api/status` and the `status`
  command.

- **SPEC-9.3.10**: Shipped action files: `youtrack.yml` (interval 5m), `audit-run.yml` (interval 5m), `closed-issue-summary.yml` (interval
  24h). `examples/release-notes.yml` (weekly, gated in its input) and `examples/blog-newsletter.yml` (interval 15m, one draft
  per new blog post) are examples and are not seeded into a new install.

- **SPEC-9.3.11**: The shared Cargo target directories (`SPEC-3.10.1` through `SPEC-3.10.11`) live under the `/data` volume, which is disk-backed.

- **SPEC-9.3.12**: Restart safety: `GET /api/status` and the Status page expose a `quiet` flag that is true only when no run is open and
  no run is dispatched.

## 10. Non-functional behavior

### 10.1 Storage latency

- **SPEC-10.1.1**: Storage with the latency and throughput of spinning disks is a supported environment, including a
  volume that mixes SSD, HDD and NVMe devices (for example a RAID logical volume). Slower disk I/O MUST make an
  operation take longer and MUST NOT make it fail or give a wrong result.

- **SPEC-10.1.2**: A deadline, pool acquire timeout or retry budget on an operation backed by disk I/O (database
  access, git, builds, log and state writes) MUST be sized to catch a stalled operation, not an expected-slow one, and
  MUST NOT be the only thing standing between a slow disk and a failure.

- **SPEC-10.1.3**: The unit-test suite, on SQLite and on PostgreSQL, MUST pass on such storage without a test-specific
  timeout increase, retry or skip. A test that fails only when disk I/O is slow is a defect in the code or the fixture.

- **SPEC-10.1.4**: A timeout, pool exhaustion or similar failure caused by slow disk I/O MUST be reported as that
  failure with the operation and its elapsed time, and MUST NOT be retried silently or recorded as success.

### 10.2 Runtime behavior

- **SPEC-10.2.1**: Logging: JSON lines through `tracing`. Default filter `info,claude_run=info,sqlx=warn`. Destination is stdout, except
  `mcp stdio` which logs to stderr so stdout carries only protocol frames. `serve --detach` redirects both to
  `<state dir>/logs/daemon.log`. The first line of `serve` is `Server started` with version and pid. The container
  image runs its default command foregrounded (`serve --no-socket`, no `--detach`), so its logs are its stdout, left
  for the container runtime's own log driver to capture rather than redirected to a file. Two argv pre-scans run
  before clap parses the real CLI (`mcp stdio` detection for the trace writer, and `--color`): clap colors its own
  help/usage/error output as part of parsing itself, so the color choice must be known before that call, not read
  back from its result.

- **SPEC-10.2.2**: Diagnostics: warnings and errors that concern a run or delivery are also stored in `run_events` and shown on `/logs`.

- **SPEC-10.2.3**: Error handling: invalid action YAML, unknown config keys and unsupported database schemes fail with a message naming the
  value. API errors carry a JSON message and a non-2xx status for conflicts, unknown names and unavailable queues.

- **SPEC-10.2.4**: Database connection to PostgreSQL retries for a bounded deadline, then fails naming the host.

- **SPEC-10.2.5**: Concurrency: a global permit cap plus per-action caps, each floored to 1 even when configured as 0; a key gate
  serializes jobs that share a concurrency key. Changing a cap at runtime (global resize, or an action's
  `max_parallel` edited on disk) swaps in a new semaphore sized to the new cap, and permits already held continue
  draining against the old one, so the new size is only exactly enforced once those in-flight jobs finish. No
  fairness or ordering is guaranteed among jobs waiting on the same key or a saturated cap: a deferred job is simply
  left queued for the next pickup, and which deferred job wins the key or a permit next is undetermined.

- **SPEC-10.2.6**: Blocking: every synchronous subprocess exec or blocking sleep reached from async code runs through a
  `block_in_place` wrapper, so a long-running child (`yt`/`fj`/`git`/`claude`/`nu`, or a poll loop) never pins a
  multi-thread tokio worker or holds a pooled DB connection unpollable for its duration; the wrapper falls through to
  a direct call under a current-thread runtime (e.g. `#[tokio::test]`), which `block_in_place` would otherwise panic
  on.

- **SPEC-10.2.7**: Timeouts: per-job `claude` wall clock (default 600 seconds), review session (1800), CI-failure analysis (600).

- **SPEC-10.2.8**: Time rendering: stored UTC timestamps are rendered through the `preferences` timezone, locale and format.

## 11. CI

### 11.1 Unit-test job

- **SPEC-11.1.1**: The PostgreSQL pass of the unit-test job in `.forgejo/workflows/check.yml` MUST run through
  `claude-run test-postgres --network <job network>` (`SPEC-6.6.1`), with the job container's network read from the
  container the runner names in `JOB_CONTAINER_NAME`, and MUST NOT use a `services: postgres` container: a service's
  `options` cannot turn durability off, and a durable server on the runner's shared array made the pass take an hour
  (run #764) where the non-durable one took minutes (run #746). Each unit-test step MUST carry a `timeout-minutes` far
  below the runner's 3 hour job limit. The non-durable server is not a timeout increase, retry or skip: `SPEC-10.1.3`
  still holds for the suite on slow storage.

### 11.2 Specification changes

This repository adopts the shared standard on specification changes (common `PSTD-1.1.4` through `PSTD-1.1.14`,
`SPEC-12.1.1`), so a requirement it states is cited by its common id and not restated here. The requirements below keep
their ids and each names the common requirement that replaced it.

- **SPEC-11.2.1**: Superseded by common PSTD-1.1.4.

- **SPEC-11.2.2**: Superseded by common PSTD-1.1.5.

- **SPEC-11.2.3**: Superseded by common PSTD-1.1.6.

- **SPEC-11.2.4**: Superseded by common PSTD-1.1.7.

- **SPEC-11.2.5**: Superseded by common PSTD-1.1.8.

- **SPEC-11.2.6**: Superseded by common PSTD-1.1.9.

- **SPEC-11.2.7**: Superseded by common PSTD-1.1.10.

- **SPEC-11.2.8**: Superseded by common PSTD-1.1.11.

- **SPEC-11.2.9**: Superseded by common PSTD-1.1.12.

### 11.3 Branch flow

- **SPEC-11.3.1**: A change MUST reach `main` through `develop`: a working branch is merged into `develop` by a pull
  request, and `develop` is merged into `main` by a pull request that a person merges. This does not apply to a
  pull request from `specification` (`SPEC-11.2.1`), which targets `main` directly.

- **SPEC-11.3.2**: A push to a branch other than `main` and `develop` MUST NOT start a workflow.

- **SPEC-11.3.3**: A pull request whose base is `develop`, and a push to `develop`, MUST run the minimal checks of
  `SPEC-11.3.4` and no other check. The image publication of `SPEC-11.3.5` is not a check. A pull request whose base is
  `main`, and a push to `main`, MUST run the full checks of `SPEC-11.3.4`.

- **SPEC-11.3.4**: The minimal checks are the secrets scan, `check-spelling`, `check-dprint` (common `PSTD-1.3.7`),
  `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings` and the `CLAUDE.md` guard. They MUST NOT run a build, the unit tests or an
  image build. The full checks are the minimal checks plus the build, the unit-test suite on SQLite and on PostgreSQL
  (`SPEC-11.1.1`, `SPEC-5.6.1` through `SPEC-5.6.12`) and the builder-stage image compile, which is not pushed.

- **SPEC-11.3.5**: A push to `develop` MUST build the production image and publish it as `latest`. A push of a `v*` tag
  MUST publish the image under that version tag only. A push to `main` MUST NOT publish any image tag. The publication
  mode MUST be derived from the workflow trigger (`SPEC-9.2.1` through `SPEC-9.2.2`), never from `git describe`.

- **SPEC-11.3.6**: The image publication run MUST NOT be a required status check on `develop` or `main`, and a failure
  of it MUST remain visible as a failed run. A push to `develop` MUST cancel a `develop` publication that is still
  running. A tag publication MUST NOT be cancelled.

- **SPEC-11.3.7**: Whether a step is skipped for a documentation-only or comment-only diff MUST be decided by the shared
  `classify-diff` action alone, for the minimal and the full checks alike (`PSTD-1.3.1`, `PSTD-1.3.2`).

## 12. Adopted profiles

### 12.1 Profile adoption

- **SPEC-12.1.1**: This repository adopts these profiles of `common`; each requirement they state is normative here as written there:

  - `common/docs/profile-specification.md`, chapter 1: Rust test build profile.
  - `common/docs/profile-specification.md`, chapter 2: PostgreSQL test profile.
  - `common/docs/profile-standards.md`, chapter 1: Repository profile.
