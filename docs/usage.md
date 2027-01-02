# Usage

## Use

The container runs the daemon (`serve --no-socket`). Run CLI commands inside it, as the runtime user:

```nu
docker compose exec --user appuser claude-bot claude-run status
```

`trigger` and `cancel` talk to the daemon over its unix socket, which the container does not open, so they fail naming
that reason; use the web UI's buttons instead. Every other command below works directly on the state store.

```nu
# Manual out-of-cycle run (needs the unix socket; in the container use the web UI).
claude-run trigger youtrack

# Status (delegates to daemon if it's up, else reads DB directly). With no socket to ask - the container's
# `serve --no-socket` - `"daemon"` still reports whether the daemon is up: "running (unix-socket API disabled by
# `serve --no-socket`)" when a marker next to the pidfile confirms it deliberately has none, "not running" when the
# pidfile shows no live process, or `{"state": "undetermined", "reason": ...}` when a live process holds the pidfile
# but neither the socket nor the marker explain why it was unreachable. `socket_expected_at` is present only in the
# "not running" and "undetermined" cases, since a confirmed `--no-socket` daemon has none to expect.
claude-run status

# Pause / resume. With no action name, it is the GLOBAL pause.
claude-run pause youtrack --reason "addressing a blocker"
claude-run resume youtrack
claude-run pause --reason "rebooting the host"
claude-run resume

# Cancel an in-flight run by id (needs a running daemon; the run lives in the daemon's process table).
claude-run cancel 42
# Cancel one job of a youtrack run; its other jobs keep running.
claude-run cancel 42 --job PROJ-123

# Action management.
claude-run action list
claude-run action show youtrack

# Secrets (encrypted at rest under CLAUDE_RUN_SECRETS_KEY_FILE; value read from stdin, never argv).
printf %s $token | claude-run secret set web-ui-token
claude-run secret list
claude-run secret delete web-ui-token

# Access check (read-only). No target checks every credential, project, and repo the actions reach.
claude-run access check
claude-run access check --project CLAUDE
claude-run access check --repo owner/repo --host forgejo.example.com

# Clear a locked-out account's TOTP enrollment (DB-direct); the next login re-enrolls.
claude-run access reset-2fa admin

# Print the build-stamped version banner. Update by pulling a newer image (see self-hosting.md).
claude-run --version
```

## Read-only troubleshooting MCP server

`claude-run mcp stdio` serves a small, read-only Model Context Protocol server over stdio: JSON-RPC frames in on stdin, JSON-RPC frames out on stdout, logs on stderr only. It is DB-direct, same as `status` or `action list`, so it needs no daemon and works identically inside the container (see [self-hosting.md](self-hosting.md#troubleshooting-mcp-server)).

It exposes exactly eight tools, each read-only (no tool ever writes):

| Tool               | Purpose                                                                                                                            |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| `get_status`       | the same blocks `claude-run status` prints, with `"source": "database"` in place of the CLI's `daemon` / `socket_expected_at` keys |
| `list_runs`        | recent runs, optionally filtered by action name or to failures only                                                                |
| `get_run`          | one run's row plus its job outcomes                                                                                                |
| `get_attempts`     | attempt-count history for one action/key pair                                                                                      |
| `get_stream_log`   | the tail of one job attempt's stream log (`tail_lines`, capped and reported as `truncated` when the log is longer)                 |
| `get_gate_output`  | the full stored output of one job attempt's failed SPEC-3.3.20 through SPEC-3.3.25 verification gate                               |
| `list_ci_failures` | recent CI-failure records, optionally filtered by state                                                                            |
| `get_ci_failure`   | one CI-failure record by id                                                                                                        |

`limit` and `tail_lines` arguments error above their max rather than silently clamping. Example client config:

```json
{
  "mcpServers": {
    "claude-run": {
      "command": "docker",
      "args": ["compose", "exec", "--no-TTY", "--user", "appuser", "claude-bot", "claude-run", "mcp", "stdio"]
    }
  }
}
```

### Same tools, over HTTP

The daemon can also serve those eight tools over MCP's Streamable HTTP transport at `/mcp`, for a client that is not
running on this host. It is off by default; set `[mcp] enabled = true` (see
[configuration.md](configuration.md#mcp-over-http)) to turn it on. Unlike `mcp stdio`, the HTTP listener is
gated behind its own OAuth 2.1 / local-account / TOTP web layer (the `mcp-web` crate), entirely separate from both the
daemon's own `[web]` dashboard auth and from `mcp stdio`'s "if you can exec into the container, you can use it"
model; see [docs/conventions/mcp.md](conventions/mcp.md#serving-the-same-tools-over-http) for the auth
model, the two key files, and the stream-log sensitivity note. A client talks to it the same way it would any OAuth-
protected MCP server: discover the server's metadata, complete the OAuth dance to obtain a bearer token, then call
tools with `Authorization: Bearer <token>` against `https://<public_url>/mcp`.

## Web UI pages

The daemon's TCP web UI (loopback by default; see [Web UI / API auth](auth.md#web-ui--api-auth)) is more than the Overview. The pages an operator
will want to know about:

- **Layout.** Every signed-in page shares one layout (`SPEC-4.3.64` through `SPEC-4.3.67`): a side navigation with an
  **Operate** group (Overview `/`, Runs `/runs`, Actions `/actions`, Logs `/logs`) and an **Insights** group (Reports
  `/reports`), and a footer pinned at its bottom with **Admin** (`/admin`), **What is new** (until the tour is dismissed), **API
  (JSON)** and the version. Each group collapses; the group an account uses least starts collapsed (never the one holding the current
  page), and a group someone opens or closes stays that way for that account. Below 761px wide the navigation sits
  behind a **Menu** button. The top bar shows the activity status (a link to `/status`), the appearance controls and the
  account menu (Accounts, What is new, Log out), and condenses once the page scrolls. `/admin` lists Settings, Secrets
  and access, Accounts and System status. Every path that existed before still answers at the same path and method.
- **Appearance** (`SPEC-4.3.74` through `SPEC-4.3.77`). Six palettes (Clarence, the default, Graphite, Phosphor, Dusk,
  Gruvbox and High contrast), each in a light and a dark variant, and a System / Light / Dark mode (Dark by default).
  The choice lives in the `claude_run_ui` cookie, which the server reads on every request, signed in or not, so the
  first paint is already right. The colors are defined once, in `src/web/palette.rs`; a unit test checks every text,
  status, border and focus pair against the Web Content Accessibility Guidelines 2.2 AA contrast minimums in all twelve variants.
- **What is new** (`SPEC-4.3.73`). After an upgrade that declares one, the Overview opens a short tour of what
  changed. Closing it with **Do not show this again** ticked (the default) dismisses it for that account and removes
  the footer link until a later release declares a new tour; unticked, the tour opens again on the next Overview
  visit. The account menu and **Show the What is new tour again** on `/settings` reopen it at any time.

- **Landing page** (`/`, signed out). On an instance behind the web login, a signed-out browser at `/` sees a short
  page describing claude-run, with Clarence (the mascot), **Sign in** and a link to the documentation, instead of
  being sent straight to `/login`. It shows no instance data. Signed in, `/` is the Overview; an instance with no
  account yet still serves only `/setup`. The mascot is `assets/mascot.png` (served at `/static/mascot.png`); replace
  it and rebuild to change the art. See `SPEC-7.16.1` through `SPEC-7.16.3`.
- **Favicon, touch icon and brand mark.** Every page links a favicon (`assets/favicon.ico`, served at
  `/static/favicon.ico`) and an apple touch icon (`assets/apple-touch-icon.png`, served at
  `/static/apple-touch-icon.png`); the header shows a small brand mark (`assets/brand-mark.png`, served at
  `/static/brand-mark.png`) before the app name. Unlike the mascot, these three carry no instance data and stay
  reachable in every gate state, including on `/login` and `/setup` while signed out. See `SPEC-4.3.38` through `SPEC-4.3.39`.
- **Runs** (`/runs`) lists every run newest first, with the same run search, filters and stream-log search as the
  Overview's recent-runs table, under the same query parameters, and pages with plain links.
- **Actions** (`/actions`) lists every action and listener with its kind, schedule, pause state, readiness,
  dependency gates, last result and next run, with the Trigger, Pause and Resume controls. `POST /actions` is unchanged.
- **Overview** (`/`, formerly the Dashboard) leads with the conditions that make work stop without anything failing: the global-pause card, the
  24h diagnostics banner (see "Access check"), the stale-dependency-gate banner,
  and the attempt-cap banner. The diagnostics banner is one line: how many `warn`/`error`
  events the last 24h holds, how many of those
  are still-open repo-access failures (whose remedy is the access check, so they are named separately), and a link to
  the Logs screen for the messages themselves. The
  stale-gate banner lists every queued issue the dependency gate has held for over an hour, with its blocker
  set, how
  long it has been held, and whether the gate's own re-evaluation deadline has passed (a "recheck overdue" gate is not
  being re-evaluated at all, so its blockers may already be resolved). A held issue keeps its Queued field value and a
  poll whose candidates are all blocked writes no run row, so without the banner the only symptom is an issue that never
  moves. The same list is on `/api/status` as `stale_gates`, so `claude-run status` reports it too. It clears itself
  when the blockers resolve. See `actions/SCHEMA.md`, "Pre-clone dependency gate".

  The attempt-cap banner is the same signal for the sibling condition: every job whose attempt counter has reached its
  action's `limits.max_attempts_per_key`, with the action, the key, the count against the cap, and the last counted
  attempt. For the `youtrack` native action, reaching the cap is no longer a silent skip: the run posts
  one comment naming the attempt count and the cap and stating that re-queueing alone will not retry it, then sets
  `AI Agent` to the configured `needs_review` label - the same label the needs-review marker and a timeout use - so the
  issue leaves Queued instead of being skipped again on every poll. A failed comment or field write logs at `error`
  naming the key and the cause, and the cap is still reported as hit either way, so the banner keeps showing the key
  until a write actually lands. The generic scripted runner has no tracker field to write, so a scripted action's cap
  hit still just skips the job with a `warn` and no outcome row, exactly as before. The same list is on `/api/status`
  as `attempt_cap_hits`, with or without the daemon. Unlike a dependency gate, the counter row does not clear itself:
  it is the durable record of the attempts, so a key stays listed until the counter is gone. The runner gives the
  operator that reset directly, per (action, key), without raising the action's whole cap or deleting the action: a
  Reset control on each banner row (`POST /api/actions/<name>/attempts/<key>/reset`, 404s an unknown key), and the
  equivalent `claude-run action reset-attempts <name> <key>` on the CLI, with or without the daemon. A reset is
  recorded at `warn` naming the discarded count, so it is not an invisible mutation, and the banner clears itself the
  moment the row is gone. Raising the action's cap instead still grants one more attempt without a reset. See
  `actions/SCHEMA.md`, "`limits`".

  A third cap bounds what a single run may WRITE rather than how often it fires: `limits.max_issues_per_run`
  (default 25) is the ceiling on issues one run may create in YouTrack. It is enforced at the provider
  boundary rather than in the agent prompt, so it holds whatever the prompt says; a run that reaches it stops creating,
  logs at `warn`, and records a run event, so a truncated filing run does not read as a clean one. Every issue create
  and every issue update the runner performs is journalled as one `youtrack issue write` line carrying the originating
  run id and the issue key. See `actions/SCHEMA.md`, "`limits`".

  A fourth cap bounds what a single run may SPEND: `limits.run_budget_usd` (unset = the action's own
  `daily_budget_usd`). It is read from the action's YAML before the run starts and never re-read, so it cannot be raised
  while the run works; raising it means editing the action and starting a new run. A run that reaches it starts no
  further job, closes its row with exit code `6`, and logs a reason naming the budget and the spend. Nothing offers to
  raise it. The runner also hands the run's remaining dollars to each `claude` child as `--max-budget-usd`, so a single
  session cannot overshoot the ceiling between the runner's own between-job checks, and warns once when the spend passes
  `limits.budget_warn_fraction` (default 0.80) of the ceiling. See `actions/SCHEMA.md`, "`limits`".

- **New action** (`/actions/new`) is a kind picker: it lists every action kind with a one-line description
  and a link to its editor. Every native kind (`youtrack`, `closed-issue-summary`) has a structured editor at
  `/actions/new/<kind>`, so no native action has to be hand-written as YAML. `scripted` is **YAML only** (its fields are nu snippets, which a form cannot
  structure); the YAML editor is at `/actions/new/raw`. An existing native action opens in its structured editor at
  `/actions/<name>/edit`, which has a field for every key the action schema accepts. The **YAML editor** button
  opens the same action as text at `/actions/<name>/edit/yaml`, and the **Structured editor** button there returns,
  each carrying the unsaved changes without writing the file. A YAML text that fails validation cannot be opened in the
  structured editor; the switch is refused with the validation message. Both editors save through the same validation
  and write path, so neither writes a file the other would reject. The scripted-pipeline keys (`env`, `secrets`,
  `input`, `filter`, `pre`, `post`, `prompt`) are not used by a native action and are preserved untouched on save.
  The two webhook listeners (`webhook-triage`, `webhook-comment`) are not action kinds and are not created
  here: they are configured on the Settings page (Webhook sources, Comment webhook) and appear on the dashboard as
  soon as their section has a source, with no restart.
- **Action detail** (`/actions/<name>`) carries an **Input errors / warnings** line: how many
  input / poll-phase diagnostics (probe failures, no-VCS drops) this action has recorded since the current serve
  started, linking to the Logs screen filtered to it. It is a signal, not a log.
- **Logs** (`/logs`) is the one diagnostics screen, in the side navigation: every `run_events` row for
  every action, undeduplicated and paginated (50 per page), filterable by a whitelisted Level / Action / Context /
  message substring and a current-serve / last-24h / all-time window. Above the table, two summary cards count the last
  24h of `warn` and `error` events grouped by `context` and by `action_name`, and each row links back to the same page
  with that filter applied over the same window. `?action=<name>` narrows it to one action, which is where the
  Overview banner, the action page's **View logs** buttons, and the permanent redirect from the former
  `/actions/<name>/events` URL all land.
- **Secrets and access** (`/secrets`, reached from Admin) holds secrets, API keys and the access check as three tabs;
  `/access` opens the same page on the access-check tab. The access check (`/access`) runs on demand: "Check all" probes every enabled `youtrack`
  action, and the form probes a named repo (`owner/name`, optional host) and/or a YouTrack project key. Results are one
  row per probe. `/secrets` grows a per-secret **Check** button that lands here with that credential's identity probe
  already run. See "Access check".
- **Reports** (`/reports`) is the historical reporting page (spend / runs / time-of-day / day-of-week),
  global by default and narrowable with `action` + `range` query params. With peering enabled (`SPEC-3.17.1` through `SPEC-3.17.22`) it also
  takes an `instance` param (`all`, `local` or a peer name), merges this instance with every peer's replicated run
  summaries by default, and names any peer that is unknown or behind with its last sync time. Its "Claude plan usage" section
  charts the Claude subscription's own rate-limit utilization (five-hour and seven-day windows, 0-100%) per `claude`
  invocation, separate from the dollar spend above: a solid line for the five-hour window, a dashed line for the
  seven-day window, a red marker for a timed-out or failed invocation, and a gap in the line (with a stated count)
  wherever an invocation's log carried no rate-limit reading at all rather than a fabricated zero. A table below the
  chart lists the 20 most recent invocations with their status and API-retry counts.
- **Status** (`/status`, renamed from About; `/about` and `/about/activity` redirect permanently) shows version + build info. Its **Activity** card carries the global Pause / Resume control and the live quiet
  indicator (see [Global pause and the restart-safety workflow](operations.md#global-pause-and-the-restart-safety-workflow)). Its **Management** part (SPEC-3.10.11) lists each shared Cargo target cache directory under `cache/cargo-target/`
  with its size, last-used time, and whether a run for that repo is in flight, with a Delete button per row and a Delete all button; a delete is refused with `409` while a run for that repo is in flight. The same part also lists the sidecar's Docker storage by
  category (SPEC-3.11.5: stopped containers, images, build cache, unreferenced volumes), each with its
  size, or "unknown" with the read's error when the usage read fails, and a Prune button that removes everything in
  that category now; a prune is refused with `409` while any run is in flight, and a failed prune is shown rather than
  swallowed. See [Docker storage prune from the Status page](operations.md#docker-storage-prune-from-the-status-page-spec-3115).

## Access check

`/secrets` lists secret NAMES only, so an expired, revoked, or under-scoped token looks exactly like a healthy one, and
the poll-time repo-access preflight leaves its issues Queued with no field change. The access check answers, on demand
and without queueing a job, both halves: is each credential still valid, and is a named repo or YouTrack project
workable by the credential that would actually be used for it.

One service (`src/access.rs`) backs three surfaces, so they cannot drift:

- **Page** `/access` (see "Web UI pages").
- **API** `POST /api/access/check` with `{"secret"?, "host"?, "repo"?, "project"?}` (an empty body checks everything),
  returning the typed report as JSON.
- **CLI** `claude-run access check [--repo owner/name] [--host <host>] [--project <KEY>] [--secret <name>]`, which
  delegates to the daemon over the unix socket when it is up and runs the same service against the DB when it is not.
  It prints the report and **exits non-zero when any probe failed**, so it works as a deployment smoke test.

The probes, per enabled `youtrack` action:

| Probe            | Command                                                   | What it proves                                                                         |
| ---------------- | --------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Tracker identity | `yt auth verify`                                          | the token is valid; the row names the authenticated login                              |
| Project read     | `yt project show <KEY>`                                   | the project is readable by that token                                                  |
| VCS binding      | `yt project vcs list <KEY> --enabled-only`                | an enabled binding exists, and which host / repo it resolves to                        |
| Query            | `yt list --query="<action query> project: <KEY>" --top 1` | the action's own query executes under that credential                                  |
| Forge identity   | `fj whoami` (or the GitHub identity read)                 | which forge account the PR would be opened as                                          |
| Repo access      | `Forge::repo_access`                                      | both scope categories the PR path crosses, the same probe the poll-time preflight runs |

With no target named, the check resolves the projects the action's own query reaches (up to 10; a larger set says so in
its own row rather than truncating silently) and the repos those projects bind to. Credentials are materialized exactly
as a job materializes them (`JobCredentials::materialize`, keyed by the resolved host) and scrubbed when the probe ends,
so the check exercises the real per-job credential path instead of quietly falling back to host auth. **No secret value
is ever returned or rendered**: a row names the secret, the probe command, and the failure text only.

Every probe is read-only. A capability only a write could prove (opening a PR, writing the `AI Agent` field, commenting)
is reported as **`unverifiable`** with the reason, never as a pass; a write probe would leave real PRs and real issue
edits behind. `unverifiable` rows do not count as failures for the CLI exit code.

A YouTrack project the token cannot read comes back as HTTP 400 `invalid_query`, not a 401, which reads as a broken
query; the row's remediation says what it really is. A failed repo probe carries the `probe_denied` text verbatim, which
names the scope or the permission grant to add (see "Forge repo-access preflight" in `actions/SCHEMA.md`).

For a GitHub-bound project, the VCS binding probe resolving to an empty repo (no `owner/repo` after the host) means the
token can read the project but lacks **Update Project** permission, which is what gates YouTrack's own visibility into
the GitHub VCS integration's resolved path (see [Service auth](auth.md#service-auth-settings---auth)); it is not a broken or missing VCS integration.

**Overview banner.** A poll-time repo-access preflight failure is recorded as a `run_events` row; the
The Overview counts those from the last 24 hours in its diagnostics banner and links to `/access`, so the operator is told
rather than having to go looking. A later poll whose preflight passes records a recovery marker for the same repo and
that count drops to zero; the marker is written only on that fail -> pass transition, so a healthy poll adds nothing to
the event log. The banner shows the count, not a table: one repeating failure would fill the operator's
first screen with byte-identical rows, so the rows live on the Logs screen.
