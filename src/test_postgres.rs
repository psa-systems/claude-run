//! `claude-run test-postgres`: a throwaway, non-durable Postgres for an agent
//! session's own Postgres-backed test runs.
//!
//! A `claude` child must never reach the runner's live
//! database. This subcommand is the replacement: it starts a private
//! `postgres` container in the Docker-in-Docker sidecar every agent session
//! already has, on a tmpfs with durability off (fsync/synchronous_commit/
//! full_page_writes/autovacuum as `-c` arguments; a throwaway database does not need to survive a crash, and skipping
//! those writes is most of the measured speedup), runs `<command>` with
//! `DATABASE_URL` / `CLAUDE_RUN_TEST_DATABASE_URL` pointed at it, and tears the
//! container down no matter how the command ends: normal exit, failure,
//! SIGINT/SIGTERM, or a failed startup step. An orphan sweep at the start of
//! every invocation stops any earlier container whose owning pid has since
//! died, since containers started by hand are not reliably removed.

use std::io::Write as _;
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use tracing::warn;

use crate::error::{Error, Result};

/// SPEC-6.6.1.
pub const DEFAULT_IMAGE: &str = "docker.io/postgres:18.4-alpine3.23";
/// SPEC-6.6.1.
pub const LABEL_KEY: &str = "claude-run.test-postgres";
/// SPEC-6.6.1: the owning process's pid namespace. A pid means
/// something only inside its own namespace, and every CI job is a container
/// with its own, on one shared Docker daemon.
pub const LABEL_PIDNS_KEY: &str = "claude-run.test-postgres.pidns";
/// A container not from this pid namespace is swept only once older than
/// this, far past the CI job limit, so a killed job's leftovers still go.
const FOREIGN_MAX_AGE_SECS: i64 = 6 * 60 * 60;

const PG_READY_TIMEOUT: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How long the URL handed to the command may stay unreachable from this
/// process after `psql` inside the container already answers. SPEC-6.6.1.
const REACH_TIMEOUT: Duration = Duration::from_secs(20);

/// `--image` / `--init-sql` / `--network` options for a `test-postgres`
/// invocation. SPEC-6.6.1.
#[derive(Debug, Clone, Default)]
pub struct Opts {
    pub image: Option<String>,
    pub init_sql: Vec<PathBuf>,
    /// Join this Docker network instead of publishing a loopback port, for a
    /// caller that is itself a container on that network (CI).
    pub network: Option<String>,
}

impl Opts {
    fn image(&self) -> &str {
        self.image.as_deref().unwrap_or(DEFAULT_IMAGE)
    }
}

/// The signal most recently caught by our handler, 0 when none has arrived.
/// Set only from the handler (async-signal-safe: a single atomic store) and
/// polled from every wait loop below.
static CAUGHT_SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn record_signal(sig: i32) {
    CAUGHT_SIGNAL.store(sig, Ordering::SeqCst);
}

/// Install handlers for SIGINT and SIGTERM so a signal during startup, the
/// readiness wait, or the child's run is observed rather than killing us
/// before teardown runs.
fn install_signal_handlers() {
    unsafe {
        libc::signal(libc::SIGINT, record_signal as *const () as usize);
        libc::signal(libc::SIGTERM, record_signal as *const () as usize);
    }
}

fn caught_signal() -> Option<i32> {
    match CAUGHT_SIGNAL.load(Ordering::SeqCst) {
        0 => None,
        sig => Some(sig),
    }
}

/// Run `docker <args>`, redacting `redact` out of any error. Used for every
/// non-interactive docker call (run, port, exec, stop, ps): no stdin, output
/// captured.
fn docker(args: &[&str], redact: &[&str]) -> Result<std::process::Output> {
    Command::new("docker")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| docker_error("docker", args, &e.to_string(), redact))
}

/// Run `docker exec -i <name> <rest>` feeding `stdin` to the child, used for
/// every `psql` invocation (the `SHOW fsync` read-back and each
/// `--init-sql` file). Never includes the password: `psql` connects over the
/// container's local unix socket, which the official image trusts
/// unconditionally.
fn docker_exec_stdin(name: &str, psql_args: &[&str], stdin: &str) -> Result<std::process::Output> {
    let mut args = vec!["exec", "-i", name];
    args.extend_from_slice(psql_args);
    let mut child = Command::new("docker")
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| docker_error("docker", &args, &e.to_string(), &[]))?;
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(stdin.as_bytes())
        .map_err(|e| docker_error("docker", &args, &e.to_string(), &[]))?;
    child
        .wait_with_output()
        .map_err(|e| docker_error("docker", &args, &e.to_string(), &[]))
}

fn redact_str(mut s: String, redact: &[&str]) -> String {
    for secret in redact {
        if !secret.is_empty() {
            s = s.replace(secret, "<redacted>");
        }
    }
    s
}

fn docker_error(binary: &str, args: &[&str], message: &str, redact: &[&str]) -> Error {
    Error::TestPostgresFailed {
        stage: redact_str(format!("{binary} {}", args.join(" ")), redact),
        message: redact_str(message.to_string(), redact),
    }
}

fn fail(stage: impl Into<String>, message: impl Into<String>) -> Error {
    Error::TestPostgresFailed {
        stage: stage.into(),
        message: message.into(),
    }
}

/// Exact `docker run` arguments for the container. Pure and unit-testable
/// without a docker binary; `password` is accepted as an owned string so a
/// test can pick a non-secret value and assert the exact argument list.
/// With `network`, the container joins that network and nothing is
/// published; without it, port 5432 is published on the Docker host's
/// loopback. SPEC-6.6.1.
pub fn docker_run_args(
    name: &str,
    pid: u32,
    image: &str,
    password: &str,
    network: Option<&str>,
) -> Vec<String> {
    let (reach_flag, reach_value) = match network {
        Some(net) => ("--network", net.to_string()),
        None => ("--publish", "127.0.0.1::5432".to_string()),
    };
    vec![
        "run".into(),
        "--detach".into(),
        "--rm".into(),
        "--name".into(),
        name.into(),
        "--label".into(),
        format!("{LABEL_KEY}={pid}"),
        "--label".into(),
        format!("{LABEL_PIDNS_KEY}={}", own_pid_namespace()),
        reach_flag.into(),
        reach_value,
        "--shm-size".into(),
        "256m".into(),
        "--memory".into(),
        "4g".into(),
        // PG 18 keeps PGDATA under /var/lib/postgresql/18/docker. Measured peak 404 MiB
        // (CI run #1455), so 2g leaves headroom and still fits the 4g cap.
        "--tmpfs".into(),
        "/var/lib/postgresql:rw,size=2g".into(),
        "-e".into(),
        "POSTGRES_USER=postgres".into(),
        "-e".into(),
        "POSTGRES_DB=postgres".into(),
        "-e".into(),
        format!("POSTGRES_PASSWORD={password}"),
        image.into(),
        // The Postgres test leg runs many fixtures in parallel,
        // each with its own small pool, plus the clone/cleanup connections;
        // 100 (the default) is too few once that parallelism is raised. A
        // throwaway server can afford the headroom. Server flags follow the
        // image name, which the official entrypoint forwards to `postgres`.
        "-c".into(),
        "max_connections=200".into(),
        // Durability off at start (a throwaway server needs no crash safety);
        // autovacuum off since each pass invalidates the shared relation cache file.
        "-c".into(),
        "fsync=off".into(),
        "-c".into(),
        "full_page_writes=off".into(),
        "-c".into(),
        "synchronous_commit=off".into(),
        "-c".into(),
        "autovacuum=off".into(),
    ]
}

/// `claude-run-test-postgres-<pid>-<nonce>`: unique per invocation, and the
/// pid in the name (also carried separately in the label) is what the orphan
/// sweep keys its liveness check on. SPEC-6.6.1.
pub fn container_name(pid: u32, nonce: &str) -> String {
    format!("claude-run-test-postgres-{pid}-{nonce}")
}

fn random_hex(bytes: usize) -> Result<String> {
    let mut buf = vec![0u8; bytes];
    getrandom::getrandom(&mut buf)
        .map_err(|e| fail("random", format!("reading random bytes: {e}")))?;
    Ok(hex::encode(buf))
}

/// This process's pid namespace, as `/proc/self/ns/pid` names it
/// (`pid:[4026531836]`); empty where it cannot be read. SPEC-6.6.1.
pub fn own_pid_namespace() -> String {
    std::fs::read_link("/proc/self/ns/pid")
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// One labelled container as `docker ps` lists it. SPEC-6.6.1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PsEntry {
    pub name: String,
    /// The owning pid, when the label is a plain integer.
    pub pid: Option<u32>,
    /// The owner's pid namespace; empty on a container that predates the
    /// label.
    pub pidns: String,
    /// Creation time, Unix seconds, when docker's `CreatedAt` parses.
    pub created: Option<i64>,
}

/// The `docker ps --format` that [`parse_ps_line`] reads.
fn ps_format() -> String {
    format!(
        "{{{{.Names}}}}\t{{{{.Label \"{LABEL_KEY}\"}}}}\t{{{{.Label \"{LABEL_PIDNS_KEY}\"}}}}\t{{{{.CreatedAt}}}}"
    )
}

/// Parse one `docker ps` line in [`ps_format`]: name, pid label, pid
/// namespace label, `CreatedAt` (`2026-11-05 17:09:05 +0000 UTC`). SPEC-6.6.1.
pub fn parse_ps_line(line: &str) -> Option<PsEntry> {
    let mut parts = line.split('\t');
    let name = parts.next()?.trim();
    if name.is_empty() {
        return None;
    }
    let pid = parts.next().and_then(|p| p.trim().parse().ok());
    let pidns = parts.next().unwrap_or("").trim().to_string();
    let created = parts.next().and_then(|c| {
        // Drop the trailing zone name, which chrono cannot parse.
        let c = c.trim();
        let c = c.rsplit_once(' ').map_or(c, |(head, _)| head);
        chrono::DateTime::parse_from_str(c, "%Y-%m-%d %H:%M:%S %z")
            .ok()
            .map(|t| t.timestamp())
    });
    Some(PsEntry {
        name: name.to_string(),
        pid,
        pidns,
        created,
    })
}

/// SPEC-6.6.1.
pub fn parse_ps_output(output: &str) -> Vec<PsEntry> {
    output.lines().filter_map(parse_ps_line).collect()
}

/// Whether `pid` still names a live process. `ESRCH` is "no such process";
/// any other `kill(pid, 0)` outcome (success, or `EPERM` for a pid that
/// exists but we may not signal) means it is still alive.
fn pid_is_alive(pid: u32) -> bool {
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// SPEC-6.6.1: whether `entry` is an orphan this run may stop. A
/// container from this pid namespace is one when its owning pid is dead. Any
/// other one, from another namespace (another CI job's container on the same
/// Docker daemon) or from before the namespace label, is judged by age alone:
/// its pid means nothing here, and stopping it would kill another live run.
pub fn is_orphan(entry: &PsEntry, own_pidns: &str, now: i64, alive: impl Fn(u32) -> bool) -> bool {
    if !own_pidns.is_empty() && entry.pidns == own_pidns {
        return entry.pid.is_some_and(|pid| !alive(pid));
    }
    entry
        .created
        .is_some_and(|created| now - created > FOREIGN_MAX_AGE_SECS)
}

/// Stop every labelled container that [`is_orphan`] says is one, and return
/// the names stopped (for the "one line per container stopped" requirement;
/// the caller prints them). SPEC-6.6.1.
pub fn sweep_orphans() -> Result<Vec<String>> {
    let format = ps_format();
    let out = docker(
        &[
            "ps",
            "--filter",
            &format!("label={LABEL_KEY}"),
            "--format",
            &format,
        ],
        &[],
    )?;
    if !out.status.success() {
        return Err(docker_error(
            "docker",
            &["ps", "--filter", &format!("label={LABEL_KEY}")],
            &String::from_utf8_lossy(&out.stderr),
            &[],
        ));
    }
    let own = own_pid_namespace();
    let now = chrono::Utc::now().timestamp();
    let mut stopped = Vec::new();
    for entry in parse_ps_output(&String::from_utf8_lossy(&out.stdout)) {
        if is_orphan(&entry, &own, now, pid_is_alive) {
            stop_container(&entry.name)?;
            stopped.push(entry.name);
        }
    }
    Ok(stopped)
}

fn stop_container(name: &str) -> Result<()> {
    let out = docker(&["stop", name], &[])?;
    if !out.status.success() {
        return Err(docker_error(
            "docker stop",
            &[name],
            &String::from_utf8_lossy(&out.stderr),
            &[],
        ));
    }
    Ok(())
}

/// `docker port <name> 5432/tcp` reads back as `127.0.0.1:NNNNN`; take the
/// port after the last `:`.
fn parse_port(output: &str) -> Option<u16> {
    output.trim().rsplit(':').next()?.parse().ok()
}

fn read_host_port(name: &str) -> Result<u16> {
    let out = docker(&["port", name, "5432/tcp"], &[])?;
    if !out.status.success() {
        return Err(docker_error(
            "docker port",
            &[name, "5432/tcp"],
            &String::from_utf8_lossy(&out.stderr),
            &[],
        ));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    parse_port(&stdout).ok_or_else(|| fail("docker port", format!("unparseable output: {stdout}")))
}

/// Wait for a connection to succeed, using `psql` itself rather than
/// `pg_isready`: `pg_isready` can report ready during the brief window before
/// the official postgres image's entrypoint restarts the server, and a report
/// from a different client is no guarantee that `psql`'s own connection (the
/// one every step after this one makes) will succeed against the same unix
/// socket. Connecting with `psql` here means a ready report cannot precede
/// the restart that would otherwise break the next step.
fn wait_pg_ready(name: &str) -> Result<()> {
    let deadline = Instant::now() + PG_READY_TIMEOUT;
    loop {
        if let Some(sig) = caught_signal() {
            return Err(fail("pg ready", format!("interrupted by signal {sig}")));
        }
        let out = docker(
            &[
                "exec",
                name,
                "psql",
                "--username",
                "postgres",
                "--command",
                "SELECT 1",
            ],
            &[],
        )?;
        if out.status.success() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let logs = docker(&["logs", "--tail", "50", name], &[])
                .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                .unwrap_or_default();
            return Err(fail(
                "pg ready",
                format!("postgres did not become ready within {PG_READY_TIMEOUT:?}: {logs}"),
            ));
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// Open a TCP connection to `host:port` from this process, the way the
/// command will. `psql` inside the container answering says nothing about
/// whether the command can reach the server: when this process runs in a
/// container of its own (a CI job), the loopback a published port sits on is
/// the Docker host's, not ours. Failing here, within seconds and
/// with the cause named, beats every test timing out on its pool. SPEC-6.6.1.
fn wait_reachable(host: &str, port: u16) -> Result<()> {
    let deadline = Instant::now() + REACH_TIMEOUT;
    let mut last_err = String::from("no address resolved");
    loop {
        if let Some(sig) = caught_signal() {
            return Err(fail("reachable", format!("interrupted by signal {sig}")));
        }
        match (host, port).to_socket_addrs() {
            Ok(addrs) => {
                for addr in addrs {
                    match TcpStream::connect_timeout(&addr, Duration::from_secs(2)) {
                        Ok(_) => return Ok(()),
                        Err(e) => last_err = format!("{addr}: {e}"),
                    }
                }
            }
            Err(e) => last_err = e.to_string(),
        }
        if Instant::now() >= deadline {
            return Err(fail(
                "reachable",
                format!(
                    "postgres answers inside its container but {host}:{port} is not reachable from here within {REACH_TIMEOUT:?} ({last_err}); if this runs in a container, pass --network with that container's Docker network"
                ),
            ));
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

fn psql_args() -> [&'static str; 5] {
    ["psql", "--username", "postgres", "--set", "ON_ERROR_STOP=1"]
}

/// How long a connection may keep failing on a restart shape after
/// `pg_isready` already reported ready: "the database system is starting
/// up" / "shutting down", or the socket file briefly disappearing between
/// that readiness check and the next connection attempt. The official
/// postgres image's entrypoint restarts the server once after its own
/// `initdb`, and `pg_isready` can observe the brief ready window before that
/// restart; retrying here rides out that restart instead of treating it as a
/// real failure.
const RESTART_WINDOW: Duration = Duration::from_secs(20);

/// Whether a `psql` connection failure looks like the official postgres
/// image's entrypoint restart rather than a real failure: the two messages
/// `psql` prints while the server is coming up or down, or a missing unix
/// socket, which is what `psql` reports when the restart has torn the socket
/// down between `wait_pg_ready` succeeding and this connection attempt.
fn is_restart_error(stderr: &str) -> bool {
    stderr.contains("the database system is starting up")
        || stderr.contains("the database system is shutting down")
        || (stderr.contains("No such file or directory")
            && stderr.contains("Is the server running locally"))
}

/// Run `docker exec -i <name> <psql_args>` feeding `stdin`, retrying for up
/// to [`RESTART_WINDOW`] while [`is_restart_error`] holds. Returns whatever
/// output `docker_exec_stdin` last produced, success or failure; the caller
/// turns a still-failing output into its own stage-specific error. The first
/// retry is logged at `warn` so a slow restart is visible without failing
/// the run.
fn exec_with_restart_retry(
    name: &str,
    psql_args: &[&str],
    stdin: &str,
) -> Result<std::process::Output> {
    let deadline = Instant::now() + RESTART_WINDOW;
    let mut warned = false;
    loop {
        let out = docker_exec_stdin(name, psql_args, stdin)?;
        if out.status.success() {
            return Ok(out);
        }
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        if !is_restart_error(&stderr) || Instant::now() >= deadline {
            return Ok(out);
        }
        if !warned {
            warn!(
                container = name,
                stderr = %stderr,
                "postgres looks mid-restart; retrying the connection",
            );
            warned = true;
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

fn apply_sql(name: &str, stage: &str, sql: &str) -> Result<()> {
    let mut args = vec![name];
    args.extend_from_slice(&psql_args());
    args.push("--file");
    args.push("-");

    let out = exec_with_restart_retry(name, &args[1..], sql)?;
    if out.status.success() {
        return Ok(());
    }
    Err(docker_error(
        stage,
        &args,
        &String::from_utf8_lossy(&out.stderr),
        &[],
    ))
}

/// Confirm the `-c fsync=off` server argument took effect. SPEC-6.6.1.
fn verify_durability_off(name: &str) -> Result<()> {
    let args = vec![
        name,
        "psql",
        "--username",
        "postgres",
        "--no-align",
        "--tuples-only",
        "--command",
        "SHOW fsync",
    ];
    let out = exec_with_restart_retry(name, &args[1..], "")?;
    if !out.status.success() {
        return Err(docker_error(
            "SHOW fsync",
            &args,
            &String::from_utf8_lossy(&out.stderr),
            &[],
        ));
    }
    let reading = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if reading != "off" {
        return Err(fail(
            "SHOW fsync",
            format!("expected `off`, read back `{reading}`"),
        ));
    }
    Ok(())
}

fn apply_init_files(name: &str, files: &[PathBuf]) -> Result<()> {
    for file in files {
        let sql = std::fs::read_to_string(file)
            .map_err(|e| fail("init-sql", format!("reading {}: {e}", file.display())))?;
        apply_sql(name, &format!("init-sql {}", file.display()), &sql)?;
    }
    Ok(())
}

/// Spawn `command` with the Postgres env vars set, inheriting stdio. Returns
/// the spawned [`Child`] so the caller can poll it alongside the signal flag.
fn spawn_command(command: &[String], url: &str, container_name: &str) -> Result<Child> {
    let (program, rest) = command
        .split_first()
        .ok_or_else(|| fail("spawn", "no command given"))?;
    Command::new(program)
        .args(rest)
        .env("DATABASE_URL", url)
        .env("CLAUDE_RUN_TEST_DATABASE_URL", url)
        .env("CLAUDE_RUN_TEST_POSTGRES_CONTAINER", container_name)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|e| fail("spawn", format!("{program}: {e}")))
}

/// Poll `child` to completion, returning its exit code (128 + signal if it was
/// killed by one) unless our own process catches SIGINT/SIGTERM first, in
/// which case the child is terminated and `Err` carries the signal so the
/// caller can still run teardown before propagating it.
fn wait_for_child(mut child: Child) -> Result<i32> {
    loop {
        if let Some(status) = child.try_wait().map_err(Error::Io)? {
            if let Some(sig) = status.signal() {
                return Ok(128 + sig);
            }
            return Ok(status.code().unwrap_or(1));
        }
        if let Some(sig) = caught_signal() {
            unsafe {
                libc::kill(child.id() as libc::pid_t, sig);
            }
            let _ = child.wait();
            return Err(fail("interrupted", format!("caught signal {sig}")));
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// Run `test-postgres`: sweep orphans, start a container, verify durability is off,
/// apply `--init-sql` files, run `command`, tear the container down, and
/// return the exit code to propagate. Teardown always runs once the container
/// has started, even when an earlier step, the command, or a signal is what
/// ends the run; a teardown failure is folded into the returned error rather
/// than swallowed, and wins over a successful command's own exit code.
/// SPEC-6.6.1.
pub fn run(opts: &Opts, command: &[String]) -> Result<i32> {
    install_signal_handlers();

    for name in sweep_orphans()? {
        println!("test-postgres: stopped orphaned container {name}");
    }

    if command.is_empty() {
        return Err(fail("test-postgres", "no command given after `--`"));
    }

    let pid = std::process::id();
    let nonce = random_hex(4)?;
    let name = container_name(pid, &nonce);
    let password = random_hex(16)?;
    let image = opts.image().to_string();

    // SPEC-3.14.4: when the runner set a span file, report the two steps
    // only this process can time. A failed report is printed (the runner's
    // stream log shows it) and never fails the test run.
    let spans_file = std::env::var_os(crate::attempt_steps::STEP_SPANS_FILE_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let report = |kind, start, end, ok, detail: Option<String>| {
        let Some(path) = &spans_file else { return };
        let step = crate::attempt_steps::FileStep {
            kind,
            start,
            end,
            ok,
            detail,
        };
        if let Err(e) = crate::attempt_steps::append_file_step(path, &step) {
            eprintln!(
                "test-postgres: writing the {} step to {} failed: {e}",
                step.kind.as_str(),
                path.display()
            );
        }
    };

    let run_args = docker_run_args(&name, pid, &image, &password, opts.network.as_deref());
    let run_args_ref: Vec<&str> = run_args.iter().map(String::as_str).collect();
    // `postgres_start`: from the container create call to its return.
    let create_start = chrono::Utc::now();
    let created = docker(&run_args_ref, &[&password]).and_then(|out| {
        if out.status.success() {
            Ok(())
        } else {
            Err(docker_error(
                "docker run",
                &run_args_ref,
                &String::from_utf8_lossy(&out.stderr),
                &[&password],
            ))
        }
    });
    let create_end = chrono::Utc::now();
    report(
        crate::attempt_steps::StepKind::PostgresStart,
        create_start,
        create_end,
        created.is_ok(),
        created.as_ref().err().map(|e| e.to_string()),
    );
    created?;

    // From here on the container exists and MUST be torn down, whatever
    // happens next; `result` captures the outcome and teardown always runs
    // before we return it.
    // `postgres_healthy`: from the create call's return to the first
    // successful probe; a probe that never succeeds is `ok = false` with the
    // last error.
    let ready = (|| -> Result<(String, u16)> {
        // On a shared network the container is reached by name on its own
        // port; otherwise through the port published on the loopback.
        let (host, port) = match opts.network {
            Some(_) => (name.clone(), 5432),
            None => ("127.0.0.1".to_string(), read_host_port(&name)?),
        };
        wait_pg_ready(&name)?;
        wait_reachable(&host, port)?;
        Ok((host, port))
    })();
    report(
        crate::attempt_steps::StepKind::PostgresHealthy,
        create_end,
        chrono::Utc::now(),
        ready.is_ok(),
        ready.as_ref().err().map(|e| e.to_string()),
    );
    let result = (|| -> Result<i32> {
        let (host, port) = ready?;
        verify_durability_off(&name)?;
        apply_init_files(&name, &opts.init_sql)?;

        let url = format!("postgres://postgres:{password}@{host}:{port}/postgres");
        let child = spawn_command(command, &url, &name)?;
        wait_for_child(child)
    })();

    match stop_container(&name) {
        Ok(()) => result,
        Err(teardown_err) => {
            eprintln!("test-postgres: teardown of {name} failed: {teardown_err}");
            match result {
                Ok(_) => Err(teardown_err),
                Err(run_err) => Err(run_err),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::write_stub;
    use std::path::Path;

    #[test]
    fn docker_run_args_match_the_spec() {
        let args = docker_run_args(
            "claude-run-test-postgres-123-abcd",
            123,
            DEFAULT_IMAGE,
            "sekret",
            None,
        );
        assert_eq!(
            args,
            vec![
                "run",
                "--detach",
                "--rm",
                "--name",
                "claude-run-test-postgres-123-abcd",
                "--label",
                "claude-run.test-postgres=123",
                "--label",
                &format!("claude-run.test-postgres.pidns={}", own_pid_namespace()),
                "--publish",
                "127.0.0.1::5432",
                "--shm-size",
                "256m",
                "--memory",
                "4g",
                "--tmpfs",
                "/var/lib/postgresql:rw,size=2g",
                "-e",
                "POSTGRES_USER=postgres",
                "-e",
                "POSTGRES_DB=postgres",
                "-e",
                "POSTGRES_PASSWORD=sekret",
                DEFAULT_IMAGE,
                "-c",
                "max_connections=200",
                "-c",
                "fsync=off",
                "-c",
                "full_page_writes=off",
                "-c",
                "synchronous_commit=off",
                "-c",
                "autovacuum=off",
            ]
        );
        assert!(!args.iter().any(|a| a.contains("--volume")));
    }

    #[test]
    fn docker_run_args_honor_image_override() {
        let args = docker_run_args("n", 1, "postgres:18.2-alpine3.23", "x", None);
        let image_at = args
            .iter()
            .position(|a| a == "postgres:18.2-alpine3.23")
            .expect("the image override appears in the args");
        // Server flags follow the image name, so the image is no longer last.
        assert_eq!(
            &args[image_at + 1..],
            &[
                "-c",
                "max_connections=200",
                "-c",
                "fsync=off",
                "-c",
                "full_page_writes=off",
                "-c",
                "synchronous_commit=off",
                "-c",
                "autovacuum=off",
            ]
        );
    }

    #[test]
    fn docker_run_args_join_a_network_instead_of_publishing() {
        let args = docker_run_args("n", 1, DEFAULT_IMAGE, "x", Some("WORKFLOW-abc"));
        let at = args.iter().position(|a| a == "--network").unwrap();
        assert_eq!(args[at + 1], "WORKFLOW-abc");
        assert!(!args.iter().any(|a| a == "--publish"));
    }

    #[test]
    fn wait_reachable_names_the_cause_and_the_fix() {
        // Bind then drop: nothing listens on that port any more.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let start = Instant::now();
        let err = wait_reachable("127.0.0.1", port).unwrap_err().to_string();
        assert!(start.elapsed() < REACH_TIMEOUT + Duration::from_secs(5));
        assert!(err.contains("not reachable from here"), "{err}");
        assert!(err.contains("--network"), "{err}");
    }

    #[test]
    fn wait_reachable_accepts_a_listening_port() {
        wait_reachable("127.0.0.1", stub_pg_port()).unwrap();
    }

    /// A port that accepts connections for the whole test run, so the stubbed
    /// `docker port` answer passes `wait_reachable`. The listener is never
    /// accepted from; the kernel completes the handshake from its backlog.
    fn stub_pg_port() -> u16 {
        static LISTENER: std::sync::OnceLock<std::net::TcpListener> = std::sync::OnceLock::new();
        LISTENER
            .get_or_init(|| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .local_addr()
            .unwrap()
            .port()
    }

    #[test]
    fn container_name_is_pid_and_nonce_qualified() {
        assert_eq!(
            container_name(42, "ab12"),
            "claude-run-test-postgres-42-ab12"
        );
    }

    #[test]
    fn parse_ps_output_reads_name_pid_namespace_and_age() {
        let out = "claude-run-test-postgres-10-aaaa\t10\tpid:[4026531836]\t2026-11-05 17:09:05 +0000 UTC\n\
                   legacy\t20\t\t2026-11-05 17:09:05 +0000 UTC\n\
                   odd\tnot-a-pid\t\tnonsense\n";
        let created = chrono::DateTime::parse_from_rfc3339("2026-11-05T17:09:05Z")
            .unwrap()
            .timestamp();
        assert_eq!(
            parse_ps_output(out),
            vec![
                PsEntry {
                    name: "claude-run-test-postgres-10-aaaa".into(),
                    pid: Some(10),
                    pidns: "pid:[4026531836]".into(),
                    created: Some(created),
                },
                PsEntry {
                    name: "legacy".into(),
                    pid: Some(20),
                    pidns: String::new(),
                    created: Some(created),
                },
                PsEntry {
                    name: "odd".into(),
                    pid: None,
                    pidns: String::new(),
                    created: None,
                },
            ]
        );
    }

    /// Run #867 stopped run #863's live Postgres because its pid
    /// was dead in #867's namespace. Only this namespace's containers are
    /// judged by pid; any other only by age.
    #[test]
    fn only_this_namespaces_containers_are_judged_by_pid() {
        let now = 1_000_000;
        let entry = |pidns: &str, pid: Option<u32>, age: i64| PsEntry {
            name: "c".into(),
            pid,
            pidns: pidns.into(),
            created: Some(now - age),
        };
        let dead = |_| false;
        let alive = |_| true;
        let own = "pid:[1]";
        assert!(
            is_orphan(&entry(own, Some(5), 60), own, now, dead),
            "ours, dead pid"
        );
        assert!(
            !is_orphan(&entry(own, Some(5), 60), own, now, alive),
            "ours, live pid"
        );
        assert!(
            !is_orphan(&entry("pid:[2]", Some(5), 60), own, now, dead),
            "another job's, however its pid looks here"
        );
        assert!(
            !is_orphan(&entry("", Some(5), 60), own, now, dead),
            "legacy, recent"
        );
        assert!(
            is_orphan(&entry("pid:[2]", Some(5), 7 * 3600), own, now, alive),
            "another job's, past six hours"
        );
        assert!(
            is_orphan(&entry("", None, 7 * 3600), own, now, alive),
            "legacy, past six hours"
        );
        let unknown_age = PsEntry {
            created: None,
            ..entry("pid:[2]", Some(5), 0)
        };
        assert!(
            !is_orphan(&unknown_age, own, now, dead),
            "no age, never swept"
        );
        assert!(
            !is_orphan(&entry("", Some(5), 60), "", now, dead),
            "an unreadable own namespace matches nothing"
        );
    }

    #[test]
    fn parse_port_reads_the_loopback_publish() {
        assert_eq!(parse_port("127.0.0.1:34567\n"), Some(34567));
        assert_eq!(parse_port(""), None);
        assert_eq!(parse_port("garbage"), None);
    }

    #[test]
    fn pid_is_alive_is_true_for_ourselves_and_false_for_a_reaped_pid() {
        assert!(pid_is_alive(std::process::id()));
        // pid 1 belongs to init in every pid namespace this runs in; a freshly
        // forked-and-waited child's pid is guaranteed dead immediately after.
        let mut child = Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        assert!(!pid_is_alive(pid));
    }

    /// End-to-end against a stub `docker` on PATH (written with
    /// `testutil::write_stub`, never `fs::write` + `set_permissions`). The stub
    /// logs every invocation's argv (space-joined) to `log_path` and answers
    /// just enough to drive `run()` through start, readiness, durability,
    /// one init-sql file, a successful child, and teardown.
    fn stub_docker(dir: &Path, log_path: &Path) {
        let script = format!(
            r#"#!/bin/sh
echo "$@" >> "{log}"
case "$1" in
  run) echo "stubcontainer" ;;
  port) echo "127.0.0.1:{pg_port}" ;;
  exec)
    shift
    if [ "$1" = "-i" ]; then shift; fi
    shift # container name
    case "$*" in
      *"SHOW fsync"*) echo "off" ;;
      *) cat > /dev/null ;;
    esac
    ;;
  stop) : ;;
  ps) : ;;
  logs) : ;;
  *) : ;;
esac
exit 0
"#,
            log = log_path.display(),
            pg_port = stub_pg_port()
        );
        write_stub(&dir.join("docker"), &script);
    }

    /// `PATH` is process-global, so every test that stubs a binary on it holds
    /// the crate-wide `testutil::path_env_lock` for its whole body.
    fn lock_path() -> crate::testutil::PathEnvGuard {
        crate::testutil::path_env_lock()
    }

    /// Restores `PATH` and the step-spans variable on drop, so a panicking test
    /// leaves the process environment as it found it.
    struct EnvRestore {
        path: Option<std::ffi::OsString>,
        spans: Option<std::ffi::OsString>,
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            unsafe {
                match &self.path {
                    Some(v) => std::env::set_var("PATH", v),
                    None => std::env::remove_var("PATH"),
                }
                match &self.spans {
                    Some(v) => std::env::set_var(crate::attempt_steps::STEP_SPANS_FILE_ENV, v),
                    None => std::env::remove_var(crate::attempt_steps::STEP_SPANS_FILE_ENV),
                }
            }
        }
    }

    fn with_stub_on_path<F: FnOnce()>(f: F) {
        with_stub_env(None, f);
    }

    /// `inherited` stands in for the span file a runner-started session passes
    /// down; the helper then clears it, so no test writes to a real run's file.
    fn with_stub_env<F: FnOnce()>(inherited: Option<&Path>, f: F) {
        let _guard = lock_path();
        let _restore = EnvRestore {
            path: std::env::var_os("PATH"),
            spans: std::env::var_os(crate::attempt_steps::STEP_SPANS_FILE_ENV),
        };
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("calls.log");
        stub_docker(dir.path(), &log_path);
        let old_path = std::env::var("PATH").unwrap_or_default();
        unsafe {
            std::env::set_var("PATH", format!("{}:{old_path}", dir.path().display()));
            if let Some(p) = inherited {
                std::env::set_var(crate::attempt_steps::STEP_SPANS_FILE_ENV, p);
            }
            std::env::remove_var(crate::attempt_steps::STEP_SPANS_FILE_ENV);
        }
        f();
    }

    /// SPEC-3.14.4: with the runner's span file set, a run
    /// reports `postgres_start` then `postgres_healthy`, back to back and ok.
    #[test]
    fn run_reports_postgres_start_and_healthy_spans_to_the_runners_file() {
        with_stub_on_path(|| {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("spans.jsonl");
            unsafe {
                std::env::set_var(crate::attempt_steps::STEP_SPANS_FILE_ENV, &file);
            }
            let code = run(
                &Opts::default(),
                &["sh".into(), "-c".into(), "exit 0".into()],
            );
            assert_eq!(code.unwrap(), 0);
            let steps = crate::attempt_steps::read_file_steps(&file).unwrap();
            let kinds: Vec<_> = steps.iter().map(|s| (s.kind, s.ok)).collect();
            assert_eq!(
                kinds,
                vec![
                    (crate::attempt_steps::StepKind::PostgresStart, true),
                    (crate::attempt_steps::StepKind::PostgresHealthy, true),
                ]
            );
            assert_eq!(steps[0].end, steps[1].start);
        });
    }

    #[test]
    fn run_propagates_the_child_exit_code() {
        with_stub_on_path(|| {
            let opts = Opts::default();
            let code = run(&opts, &["sh".into(), "-c".into(), "exit 7".into()]).unwrap();
            assert_eq!(code, 7);
        });
    }

    #[test]
    fn run_sets_the_env_vars_the_child_reads() {
        with_stub_on_path(|| {
            let opts = Opts::default();
            let marker = tempfile::NamedTempFile::new().unwrap();
            let marker_path = marker.path().to_path_buf();
            let code = run(
                &opts,
                &[
                    "sh".into(),
                    "-c".into(),
                    format!(
                        "printf '%s|%s|%s' \"$DATABASE_URL\" \"$CLAUDE_RUN_TEST_DATABASE_URL\" \"$CLAUDE_RUN_TEST_POSTGRES_CONTAINER\" > {}",
                        marker_path.display()
                    ),
                ],
            )
            .unwrap();
            assert_eq!(code, 0);
            let contents = std::fs::read_to_string(&marker_path).unwrap();
            let parts: Vec<&str> = contents.split('|').collect();
            assert_eq!(parts[0], parts[1]);
            assert!(parts[0].starts_with("postgres://postgres:"));
            assert!(parts[2].starts_with("claude-run-test-postgres-"));
        });
    }

    #[test]
    fn run_applies_init_sql_files_in_order() {
        with_stub_on_path(|| {
            let dir = tempfile::tempdir().unwrap();
            let log_path = dir.path().join("exec-order.log");
            // A second stub layer: this one records init-sql file bodies via a
            // marker the generic stub above does not produce, so build it by
            // hand instead of reusing stub_docker.
            let script = format!(
                r#"#!/bin/sh
case "$1" in
  run) echo "stubcontainer" ;;
  port) echo "127.0.0.1:{pg_port}" ;;
  exec)
    body=$(cat)
    echo "$body" >> "{log}"
    case "$body" in
      *"SHOW fsync"*) : ;;
    esac
    case "$*" in
      *"SHOW fsync"*) echo "off" ;;
    esac
    ;;
  *) : ;;
esac
exit 0
"#,
                log = log_path.display(),
                pg_port = stub_pg_port()
            );
            write_stub(&dir.path().join("docker"), &script);
            let old_path = std::env::var("PATH").unwrap_or_default();
            unsafe {
                std::env::set_var("PATH", format!("{}:{old_path}", dir.path().display()));
            }

            let a = dir.path().join("a.sql");
            let b = dir.path().join("b.sql");
            std::fs::write(&a, "-- A\n").unwrap();
            std::fs::write(&b, "-- B\n").unwrap();

            let opts = Opts {
                image: None,
                init_sql: vec![a, b],
                network: None,
            };
            let code = run(&opts, &["true".into()]).unwrap();
            assert_eq!(code, 0);

            unsafe {
                std::env::set_var("PATH", old_path);
            }

            let log = std::fs::read_to_string(&log_path).unwrap();
            let a_pos = log.find("-- A").unwrap();
            let b_pos = log.find("-- B").unwrap();
            assert!(a_pos < b_pos, "init-sql files were not applied in order");
        });
    }

    #[test]
    fn run_fails_with_no_command() {
        with_stub_on_path(|| {
            let opts = Opts::default();
            let err = run(&opts, &[]).unwrap_err();
            assert!(err.to_string().contains("no command"));
        });
    }

    #[test]
    fn run_tears_down_after_a_failing_command() {
        with_stub_on_path(|| {
            let dir = tempfile::tempdir().unwrap();
            let stop_log = dir.path().join("stop.log");
            let script = format!(
                r#"#!/bin/sh
case "$1" in
  run) echo "stubcontainer" ;;
  port) echo "127.0.0.1:{pg_port}" ;;
  exec) cat > /dev/null; case "$*" in *"SHOW fsync"*) echo off ;; esac ;;
  stop) echo "$2" >> "{log}" ;;
  *) : ;;
esac
exit 0
"#,
                log = stop_log.display(),
                pg_port = stub_pg_port()
            );
            write_stub(&dir.path().join("docker"), &script);
            let old_path = std::env::var("PATH").unwrap_or_default();
            unsafe {
                std::env::set_var("PATH", format!("{}:{old_path}", dir.path().display()));
            }

            let opts = Opts::default();
            let code = run(&opts, &["sh".into(), "-c".into(), "exit 3".into()]).unwrap();
            assert_eq!(code, 3);

            unsafe {
                std::env::set_var("PATH", old_path);
            }
            let stopped = std::fs::read_to_string(&stop_log).unwrap();
            assert!(stopped.trim().starts_with("claude-run-test-postgres-"));
        });
    }

    #[test]
    fn run_tears_down_after_a_failed_startup_step() {
        with_stub_on_path(|| {
            let dir = tempfile::tempdir().unwrap();
            let stop_log = dir.path().join("stop.log");
            // `exec` (pg_isready) always fails, so wait_pg_ready would spin for
            // 60s; shrink that by making the port step itself fail instead.
            let script = format!(
                r#"#!/bin/sh
case "$1" in
  run) echo "stubcontainer" ;;
  port) exit 1 ;;
  stop) echo "$2" >> "{log}" ;;
  *) : ;;
esac
exit 0
"#,
                log = stop_log.display()
            );
            write_stub(&dir.path().join("docker"), &script);
            let old_path = std::env::var("PATH").unwrap_or_default();
            unsafe {
                std::env::set_var("PATH", format!("{}:{old_path}", dir.path().display()));
            }

            let opts = Opts::default();
            let err = run(&opts, &["true".into()]).unwrap_err();
            assert!(err.to_string().contains("docker port"));

            unsafe {
                std::env::set_var("PATH", old_path);
            }
            let stopped = std::fs::read_to_string(&stop_log).unwrap();
            assert!(stopped.trim().starts_with("claude-run-test-postgres-"));
        });
    }

    #[test]
    fn sweep_orphans_stops_only_dead_pid_containers() {
        with_stub_on_path(|| {
            let dir = tempfile::tempdir().unwrap();
            let stop_log = dir.path().join("stop.log");
            // A dead pid: fork-and-wait a child exactly as in
            // `pid_is_alive_is_true_for_ourselves_and_false_for_a_reaped_pid`.
            let mut child = Command::new("true").spawn().unwrap();
            let dead_pid = child.id();
            child.wait().unwrap();
            let alive_pid = std::process::id();

            let script = format!(
                r#"#!/bin/sh
case "$1" in
  ps) printf 'live-container\t{alive}\t{ns}\t{created}\ndead-container\t{dead}\t{ns}\t{created}\nother-job\t{dead}\tpid:[1]\t{created}\n' ;;
  stop) echo "$2" >> "{log}" ;;
  *) : ;;
esac
exit 0
"#,
                alive = alive_pid,
                dead = dead_pid,
                ns = own_pid_namespace(),
                created = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S +0000 UTC"),
                log = stop_log.display()
            );
            write_stub(&dir.path().join("docker"), &script);
            let old_path = std::env::var("PATH").unwrap_or_default();
            unsafe {
                std::env::set_var("PATH", format!("{}:{old_path}", dir.path().display()));
            }

            let stopped = sweep_orphans().unwrap();

            unsafe {
                std::env::set_var("PATH", old_path);
            }
            assert_eq!(stopped, vec!["dead-container".to_string()]);
        });
    }

    #[test]
    fn is_restart_error_matches_the_starting_up_and_shutting_down_messages() {
        assert!(is_restart_error(
            "FATAL:  the database system is starting up"
        ));
        assert!(is_restart_error(
            "FATAL:  the database system is shutting down"
        ));
    }

    #[test]
    fn is_restart_error_matches_the_missing_socket_message() {
        let stderr = "psql: error: connection to server on socket \"/var/run/postgresql/.s.PGSQL.5432\" failed: No such file or directory\n\tIs the server running locally and accepting connections on that socket?\n";
        assert!(is_restart_error(stderr));
    }

    #[test]
    fn is_restart_error_rejects_an_unrelated_failure() {
        assert!(!is_restart_error(
            "psql: error: password authentication failed for user \"postgres\""
        ));
        assert!(!is_restart_error("No such file or directory"));
    }

    #[test]
    fn verify_durability_off_retries_the_show_fsync_read_back_through_a_restart() {
        with_stub_on_path(|| {
            let dir = tempfile::tempdir().unwrap();
            let state_path = dir.path().join("show-fsync-attempts");
            std::fs::write(&state_path, "0").unwrap();
            let script = format!(
                r#"#!/bin/sh
case "$1" in
  run) echo "stubcontainer" ;;
  port) echo "127.0.0.1:55432" ;;
  exec)
    shift
    if [ "$1" = "-i" ]; then shift; fi
    shift # container name
    case "$*" in
      *"SELECT 1"*) exit 0 ;;
      *"SHOW fsync"*)
        n=$(cat "{state}")
        n=$((n + 1))
        echo "$n" > "{state}"
        if [ "$n" -lt 2 ]; then
          echo 'psql: error: connection to server on socket "/var/run/postgresql/.s.PGSQL.5432" failed: No such file or directory' >&2
          echo '	Is the server running locally and accepting connections on that socket?' >&2
          exit 2
        fi
        echo "off"
        ;;
      *) cat > /dev/null ;;
    esac
    ;;
  stop) : ;;
  ps) : ;;
  logs) : ;;
  *) : ;;
esac
exit 0
"#,
                state = state_path.display()
            );
            write_stub(&dir.path().join("docker"), &script);
            let old_path = std::env::var("PATH").unwrap_or_default();
            unsafe {
                std::env::set_var("PATH", format!("{}:{old_path}", dir.path().display()));
            }

            let result = verify_durability_off("stubcontainer");

            unsafe {
                std::env::set_var("PATH", old_path);
            }
            result.unwrap();
            assert_eq!(std::fs::read_to_string(&state_path).unwrap().trim(), "2");
        });
    }

    #[test]
    fn password_never_appears_in_a_docker_run_failure() {
        with_stub_on_path(|| {
            let dir = tempfile::tempdir().unwrap();
            let script = r#"#!/bin/sh
case "$1" in
  ps) exit 0 ;;
  run) echo "boom: $*" >&2; exit 1 ;;
  *) exit 0 ;;
esac
"#;
            write_stub(&dir.path().join("docker"), script);
            let old_path = std::env::var("PATH").unwrap_or_default();
            unsafe {
                std::env::set_var("PATH", format!("{}:{old_path}", dir.path().display()));
            }

            let opts = Opts::default();
            let err = run(&opts, &["true".into()]).unwrap_err();

            unsafe {
                std::env::set_var("PATH", old_path);
            }
            let rendered = err.to_string();
            // The password is 32 hex chars (16 random bytes); assert the
            // rendered error contains no run of 32 hex characters at all,
            // which is stronger than checking for one specific value.
            let hex_run = rendered
                .as_bytes()
                .windows(32)
                .any(|w| w.iter().all(|b| b.is_ascii_hexdigit()));
            assert!(
                !hex_run,
                "docker run failure leaked the password: {rendered}"
            );
            assert!(rendered.contains("<redacted>"));
        });
    }

    /// A unit test that drives a failing `docker run` must not
    /// append its fake spans to the file a runner-started session inherited.
    #[test]
    fn a_failing_docker_run_never_writes_to_an_inherited_spans_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("spans.jsonl");
        with_stub_env(Some(&file), || {
            let bin = tempfile::tempdir().unwrap();
            let script = "#!/bin/sh\ncase \"$1\" in\n  ps) exit 0 ;;\n  run) echo boom >&2; exit 1 ;;\n  *) exit 0 ;;\nesac\n";
            write_stub(&bin.path().join("docker"), script);
            let old_path = std::env::var("PATH").unwrap_or_default();
            unsafe {
                std::env::set_var("PATH", format!("{}:{old_path}", bin.path().display()));
            }
            assert!(run(&Opts::default(), &["true".into()]).is_err());
            assert!(
                !file.exists(),
                "the test run wrote spans to the inherited file"
            );
        });
    }
}
