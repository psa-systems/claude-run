#!/usr/bin/env nu
# `just e2e`: boot a throwaway, standalone claude-run (SQLite, empty
# config/data/state dirs, no claude/yt/fj login) and run the Playwright suite
# in e2e/ against it. No claude CLI or forge login is needed for these UI
# checks (docs/self-hosting.md: the daemon does not require a credentials
# file to start, and `ReadinessGate` only gates action execution, never the
# web UI). Tears the instance down whether the suite passed or not: a `nu`
# script aborts on the first external command that exits non-zero, so every
# step after the server is started runs inside one `try`, and the `catch`
# still runs cleanup before re-raising the original exit code.

const PORT = 7321
const READY_TIMEOUT_SECS = 60

# Poll `/setup` until it answers (any HTTP status: the point is just that the
# TCP listener and router are up), or give up after `timeout_secs`.
def wait_until_ready [port: int, timeout_secs: int] {
    mut waited = 0
    loop {
        let reachable = (try {
            http get --allow-errors $"http://127.0.0.1:($port)/setup" | ignore
            true
        } catch {
            false
        })
        if $reachable {
            return true
        }
        if $waited >= $timeout_secs {
            return false
        }
        sleep 1sec
        $waited = $waited + 1
    }
}

def main [] {
    let tmp = (mktemp --directory)
    let config_dir = ($tmp | path join "config")
    let data_dir = ($tmp | path join "data")
    let state_dir = ($tmp | path join "state")
    let runtime_dir = ($tmp | path join "runtime")
    mkdir $config_dir $data_dir $state_dir $runtime_dir
    # A loopback bind skips auth entirely by default (src/auth.rs
    # `auth_required`), so `/setup` and `/login` would not even be mounted and
    # the dashboard would render unauthenticated. `require_auth_on_loopback`
    # forces the real gate while still binding only 127.0.0.1, matching what
    # the suite's bootstrap (`e2e/lib/bootstrap.ts`) exercises.
    "[web]\nrequire_auth_on_loopback = true\n" | save ($config_dir | path join "config.toml")

    let exit_code = (try {
        print "Building claude-run..."
        ^cargo build --bin claude-run
        # `cargo` honors `$CARGO_TARGET_DIR` over the workspace-relative
        # `target/` default; this build shares a container-wide cache that way.
        let target_dir = ($env.CARGO_TARGET_DIR? | default "target")
        let bin = ($target_dir | path join "debug" "claude-run" | path expand)

        # Hide every ambient `CLAUDE_RUN_*` variable (SMTP settings, a real
        # database URL, ...) before spawning: this instance must be reachable
        # by no real credential, and the caller's own shell (this script is
        # sometimes run from inside a claude-run agent container) may already
        # have a full production set exported.
        let kept = [CLAUDE_RUN_CONFIG_DIR CLAUDE_RUN_DATA_DIR CLAUDE_RUN_STATE_DIR CLAUDE_RUN_RUNTIME_DIR]
        let ambient = ($env | columns | where {|c| ($c | str starts-with "CLAUDE_RUN_") and $c not-in $kept })
        hide-env ...$ambient

        print $"Starting claude-run serve --no-socket on 127.0.0.1:($PORT)..."
        let job_id = (job spawn {
            with-env {
                CLAUDE_RUN_CONFIG_DIR: $config_dir
                CLAUDE_RUN_DATA_DIR: $data_dir
                CLAUDE_RUN_STATE_DIR: $state_dir
                CLAUDE_RUN_RUNTIME_DIR: $runtime_dir
            } {
                ^$bin serve --no-socket
            }
        })

        let code = (try {
            if not (wait_until_ready $PORT $READY_TIMEOUT_SECS) {
                error make {msg: $"claude-run did not answer on 127.0.0.1:($PORT) within ($READY_TIMEOUT_SECS)s"}
            }
            print "claude-run is up. Installing and running the Playwright suite..."
            cd e2e
            ^npm ci
            ^npx playwright install chromium
            ^npx playwright test
            0
        } catch {|err|
            print $"($err.msg)"
            $err.exit_code? | default 1
        })

        job kill $job_id
        $code
    } catch {|err|
        print $"($err.msg)"
        $err.exit_code? | default 1
    })

    rm --recursive --force $tmp

    if $exit_code != 0 {
        exit $exit_code
    }
}
