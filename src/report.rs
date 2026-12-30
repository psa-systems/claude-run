//! Implements SPEC-4.3.41 through SPEC-4.3.47. Shared reporting aggregations over historical
//! state.
//!
//! Both the JSON API (`/api/report/*`, [`crate::api`]) and the `/reports` HTML
//! page ([`crate::web`]) render these series, so the SQL lives here once rather
//! than inlined in two handlers.
//!
//! Sources (see the issue background):
//! - `daily_ledger(action_name, date, run_count, cost_usd)` is the canonical,
//!   already-**local**-dated rollup. It backs the daily and weekly spend / run
//!   counts and the summary totals, but has no sub-day resolution.
//! - `job_outcomes(ts, claude_cost_usd, ...)` carries UTC RFC3339 timestamps and
//!   per-job cost; it backs the time-of-day and day-of-week **spend** buckets.
//! - `runs(started_at, ended_at, ...)` carries UTC RFC3339 wall-clock; it backs
//!   run counts + run minutes for the time-resolved panels.
//!
//! All weekday / hour bucketing converts the stored UTC timestamp to the
//! daemon's **local** timezone *before* extracting the weekday / hour, so "time
//! of day" and "all Sundays" read correctly for a non-UTC operator. The pure
//! conversion is [`weekday_hour_in`]; production passes [`chrono::Local`].

use std::collections::BTreeMap;

use crate::db::DbPool;
use chrono::{DateTime, Datelike, Duration, Local, TimeZone, Timelike, Utc};
use serde::Serialize;

use crate::error::Result;

/// SPEC-4.3.41 through SPEC-4.3.47: selectable reporting window. Bounds every query by date / `ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Range {
    Last7Days,
    Last30Days,
    Last90Days,
    All,
}

impl Range {
    /// SPEC-4.3.41 through SPEC-4.3.47: "query `range` (`30d`, `90d`, other values mean all
    /// time)." Anything but `30d` / `90d` (including an absent value)
    /// defaults to all-time.
    pub fn from_param(s: &str) -> Range {
        match s {
            "7d" => Range::Last7Days,
            "30d" => Range::Last30Days,
            "90d" => Range::Last90Days,
            _ => Range::All,
        }
    }

    /// The canonical query-param spelling, for round-tripping into links / forms.
    pub fn as_param(self) -> &'static str {
        match self {
            Range::Last7Days => "7d",
            Range::Last30Days => "30d",
            Range::Last90Days => "90d",
            Range::All => "all",
        }
    }

    /// Window length in days, or `None` for all-time (no lower bound).
    fn days(self) -> Option<i64> {
        match self {
            Range::Last7Days => Some(7),
            Range::Last30Days => Some(30),
            Range::Last90Days => Some(90),
            Range::All => None,
        }
    }
}

/// Lower bound for `daily_ledger.date` (a local `YYYY-MM-DD`), or `None` for
/// all-time. A 30-day window includes today and the preceding 29 local days.
fn date_cutoff(range: Range) -> Option<String> {
    range
        .days()
        .map(|d| (Local::now().date_naive() - Duration::days(d - 1)).to_string())
}

/// Lower bound for the UTC RFC3339 `ts` / `started_at` columns, or `None` for
/// all-time. Computed as `now_utc - days`.
fn ts_cutoff(range: Range) -> Option<String> {
    range
        .days()
        .map(|d| (Utc::now() - Duration::days(d)).to_rfc3339())
}

/// SPEC-4.3.41 through SPEC-4.3.47: "All weekday / hour bucketing converts the stored UTC
/// timestamp to the daemon's local timezone before extracting the weekday /
/// hour." `weekday` is `0 = Sunday .. 6 = Saturday`, `hour` is `0..=23`.
/// Returns `None` if the timestamp fails to parse. Generic over the timezone
/// so tests can force a known offset; production passes [`chrono::Local`].
pub fn weekday_hour_in<Tz: TimeZone>(ts: &str, tz: &Tz) -> Option<(u32, u32)> {
    let dt = DateTime::parse_from_rfc3339(ts).ok()?;
    let local = dt.with_timezone(tz);
    Some((local.weekday().num_days_from_sunday(), local.hour()))
}

/// Wall-clock minutes between two UTC RFC3339 timestamps, clamped at zero, or
/// `None` if either fails to parse. Used for run minutes (`ended - started`).
fn span_minutes(started_at: &str, ended_at: &str) -> Option<f64> {
    let s = DateTime::parse_from_rfc3339(started_at).ok()?;
    let e = DateTime::parse_from_rfc3339(ended_at).ok()?;
    let ms = (e.timestamp_millis() - s.timestamp_millis()).max(0);
    Some(ms as f64 / 60_000.0)
}

/// Short weekday label for bucket index `0 = Sun .. 6 = Sat`.
fn weekday_label(idx: u32) -> &'static str {
    ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
        .get(idx as usize)
        .copied()
        .unwrap_or("?")
}

// ---- output series --------------------------------------------------------

/// SPEC-4.3.41 through SPEC-4.3.47: top-line totals over the window.
#[derive(Debug, Default, Serialize)]
pub struct Summary {
    pub range: String,
    pub action: Option<String>,
    /// Total spend from `daily_ledger` (consistent with the daily / weekly
    /// series).
    pub total_cost_usd: f64,
    /// Total run count from `daily_ledger`.
    pub total_runs: i64,
    /// Total wall-clock run minutes from `runs` (NULL `ended_at` excluded).
    pub total_run_minutes: f64,
}

#[derive(Debug, Serialize)]
pub struct DailyPoint {
    pub date: String,
    pub cost_usd: f64,
    pub run_count: i64,
}

#[derive(Debug, Serialize)]
pub struct WeeklyPoint {
    /// ISO week, formatted `YYYY-Www` (e.g. `2026-W24`).
    pub week: String,
    pub cost_usd: f64,
    pub run_count: i64,
}

#[derive(Debug, Serialize)]
pub struct WeekdayBucket {
    /// `0 = Sunday .. 6 = Saturday`.
    pub weekday: u32,
    pub label: String,
    pub cost_usd: f64,
    pub run_count: i64,
    pub run_minutes: f64,
}

#[derive(Debug, Serialize)]
pub struct HourBucket {
    /// `0..=23`, local hour.
    pub hour: u32,
    pub cost_usd: f64,
    /// Job outcomes recorded in this hour (spend activity).
    pub job_count: i64,
    /// Runs started in this hour (run activity).
    pub run_starts: i64,
}

/// SPEC-4.3.41 through SPEC-4.3.47: one `claude_invocations` row, oldest-to-newest, for the plan
/// usage chart. `five_hour_utilization` / `seven_day_utilization` are `None`
/// when the invocation's stream log had no `rate_limit_event` at all (an old
/// CLI, or a session that made no API call reporting one): those points are
/// rendered as gaps rather than a fabricated zero.
#[derive(Debug, Clone, Serialize)]
pub struct ClaudeUsagePoint {
    pub ts: String,
    pub action: String,
    pub job_key: Option<String>,
    pub ok: bool,
    pub timed_out: bool,
    pub five_hour_utilization: Option<f64>,
    pub seven_day_utilization: Option<f64>,
}

impl ClaudeUsagePoint {
    /// Neither window has a reading: this invocation's log carried no
    /// `rate_limit_event` at all, so the chart draws a gap here.
    pub fn has_no_rate_limit_data(&self) -> bool {
        self.five_hour_utilization.is_none() && self.seven_day_utilization.is_none()
    }
}

/// One row of the "most recent invocations" table.
#[derive(Debug, Clone, Serialize)]
pub struct RecentInvocation {
    pub ts: String,
    pub action: String,
    pub job_key: Option<String>,
    pub ok: bool,
    pub timed_out: bool,
    pub five_hour_utilization: Option<f64>,
    pub seven_day_utilization: Option<f64>,
    pub rate_limit_status: Option<String>,
    /// Sum of every `api_retries_json` count for this invocation (0 when the
    /// column is NULL, i.e. no retry was observed).
    pub api_retries: u64,
}

/// SPEC-4.3.41 through SPEC-4.3.47: the whole "Claude plan usage" report section: the chart
/// series plus the most-recent-invocations table, both honoring the same
/// `range`/`action` filters as the rest of `/reports`.
#[derive(Debug, Default, Serialize)]
pub struct ClaudeUsageReport {
    pub points: Vec<ClaudeUsagePoint>,
    /// Count of `points` with no rate-limit data at all, stated explicitly
    /// next to the chart rather than left for the reader to notice gaps.
    pub missing_data_count: usize,
    /// The 20 most recent invocations in the window, newest first.
    pub recent: Vec<RecentInvocation>,
}

// ---- aggregations ---------------------------------------------------------

/// SPEC-4.3.41 through SPEC-4.3.47: "`GET /report/daily`" series: daily spend + run-count from
/// `daily_ledger` (already local-dated), oldest to newest.
pub async fn daily(pool: &DbPool, range: Range, action: Option<&str>) -> Result<Vec<DailyPoint>> {
    let cutoff = date_cutoff(range);
    let mut sql = String::from(
        "SELECT date, COALESCE(SUM(cost_usd), 0.0), CAST(COALESCE(SUM(run_count), 0) AS BIGINT) \
         FROM daily_ledger WHERE 1 = 1",
    );
    if cutoff.is_some() {
        sql.push_str(" AND date >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    sql.push_str(" GROUP BY date ORDER BY date");

    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, (String, f64, i64)>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    let rows = q.fetch_all(pool).await?;
    Ok(rows
        .into_iter()
        .map(|(date, cost_usd, run_count)| DailyPoint {
            date,
            cost_usd,
            run_count,
        })
        .collect())
}

/// SPEC-4.3.41 through SPEC-4.3.47: "`GET /report/weekly`" series. ISO-week rollup of [`daily`],
/// aggregated in Rust rather than via SQLite date functions, which lack
/// ISO-week support.
pub async fn weekly(pool: &DbPool, range: Range, action: Option<&str>) -> Result<Vec<WeeklyPoint>> {
    Ok(weeks_of(daily(pool, range, action).await?))
}

/// ISO-week rollup of a daily series.
fn weeks_of(daily: Vec<DailyPoint>) -> Vec<WeeklyPoint> {
    let mut weeks: BTreeMap<String, (f64, i64)> = BTreeMap::new();
    for d in daily {
        if let Ok(date) = chrono::NaiveDate::parse_from_str(&d.date, "%Y-%m-%d") {
            let iso = date.iso_week();
            let key = format!("{}-W{:02}", iso.year(), iso.week());
            let e = weeks.entry(key).or_default();
            e.0 += d.cost_usd;
            e.1 += d.run_count;
        }
    }
    weeks
        .into_iter()
        .map(|(week, (cost_usd, run_count))| WeeklyPoint {
            week,
            cost_usd,
            run_count,
        })
        .collect()
}

/// Spend (from `job_outcomes.ts`) and `(ts, claude_cost_usd)` rows over the
/// window, optionally filtered to one action.
async fn outcome_cost_rows(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<Vec<(String, f64)>> {
    let cutoff = ts_cutoff(range);
    let mut sql = String::from("SELECT ts, claude_cost_usd FROM job_outcomes WHERE 1 = 1");
    if cutoff.is_some() {
        sql.push_str(" AND ts >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, (String, f64)>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    Ok(q.fetch_all(pool).await?)
}

/// `(started_at, ended_at)` rows over the window, optionally filtered to one
/// action. `ended_at` is `None` for in-flight / orphaned runs.
async fn run_span_rows(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<Vec<(String, Option<String>)>> {
    let cutoff = ts_cutoff(range);
    let mut sql = String::from("SELECT started_at, ended_at FROM runs WHERE 1 = 1");
    if cutoff.is_some() {
        sql.push_str(" AND started_at >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, (String, Option<String>)>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    Ok(q.fetch_all(pool).await?)
}

/// SPEC-4.3.41 through SPEC-4.3.47: "`GET /report/by-weekday`" series: spend from `job_outcomes`,
/// run count + run minutes from `runs`, bucketed by local weekday. Always
/// returns 7 buckets, Sunday first, even when empty, rather than omitting an
/// empty bucket.
pub async fn by_weekday(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<Vec<WeekdayBucket>> {
    let mut cost = [0.0_f64; 7];
    let mut runs = [0_i64; 7];
    let mut minutes = [0.0_f64; 7];

    for (ts, c) in outcome_cost_rows(pool, range, action).await? {
        if let Some((wd, _)) = weekday_hour_in(&ts, &Local) {
            cost[wd as usize] += c;
        }
    }
    for (started, ended) in run_span_rows(pool, range, action).await? {
        if let Some((wd, _)) = weekday_hour_in(&started, &Local) {
            runs[wd as usize] += 1;
            if let Some(end) = ended {
                if let Some(m) = span_minutes(&started, &end) {
                    minutes[wd as usize] += m;
                }
            }
        }
    }

    Ok((0..7)
        .map(|wd| WeekdayBucket {
            weekday: wd,
            label: weekday_label(wd).to_string(),
            cost_usd: cost[wd as usize],
            run_count: runs[wd as usize],
            run_minutes: minutes[wd as usize],
        })
        .collect())
}

/// SPEC-4.3.41 through SPEC-4.3.47: "`GET /report/by-hour`" series: spend + job activity from
/// `job_outcomes` and run starts from `runs`, bucketed by local hour. Always
/// returns 24 buckets, `0..=23`, even when empty.
pub async fn by_hour(pool: &DbPool, range: Range, action: Option<&str>) -> Result<Vec<HourBucket>> {
    let mut cost = [0.0_f64; 24];
    let mut jobs = [0_i64; 24];
    let mut starts = [0_i64; 24];

    for (ts, c) in outcome_cost_rows(pool, range, action).await? {
        if let Some((_, hour)) = weekday_hour_in(&ts, &Local) {
            cost[hour as usize] += c;
            jobs[hour as usize] += 1;
        }
    }
    for (started, _) in run_span_rows(pool, range, action).await? {
        if let Some((_, hour)) = weekday_hour_in(&started, &Local) {
            starts[hour as usize] += 1;
        }
    }

    Ok((0..24)
        .map(|hour| HourBucket {
            hour,
            cost_usd: cost[hour as usize],
            job_count: jobs[hour as usize],
            run_starts: starts[hour as usize],
        })
        .collect())
}

/// SPEC-4.3.41 through SPEC-4.3.47: "`GET /report/summary`" totals: spend + run count from
/// `daily_ledger`, run minutes from `runs` (the only source with both
/// endpoints; NULL `ended_at` excluded).
pub async fn summary(pool: &DbPool, range: Range, action: Option<&str>) -> Result<Summary> {
    let cutoff_date = date_cutoff(range);
    let mut sql = String::from(
        "SELECT COALESCE(SUM(cost_usd), 0.0), CAST(COALESCE(SUM(run_count), 0) AS BIGINT) \
         FROM daily_ledger WHERE 1 = 1",
    );
    if cutoff_date.is_some() {
        sql.push_str(" AND date >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, (f64, i64)>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff_date {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    let (total_cost_usd, total_runs) = q.fetch_one(pool).await?;

    let total_run_minutes = run_span_rows(pool, range, action)
        .await?
        .into_iter()
        .filter_map(|(started, ended)| ended.and_then(|e| span_minutes(&started, &e)))
        .sum();

    Ok(Summary {
        range: range.as_param().to_string(),
        action: action.map(str::to_string),
        total_cost_usd,
        total_runs,
        total_run_minutes,
    })
}

// ---- replicated (peered) series -------------------------------------------

/// Which store the five merged series (`daily`, `weekly`, `by_weekday`,
/// `by_hour`, `summary`) read (`SPEC-3.17.11`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// Peering is off: `daily_ledger`, `job_outcomes` and `runs`, as before.
    Ledger,
    /// Peering is on: `run_summaries`, for one origin or, with `None`, every
    /// origin this store holds (this instance and each peer).
    Summaries { instance_id: Option<String> },
}

/// One `run_summaries` row's reporting columns: `(started_at, ended_at,
/// cost_usd)`.
type SummaryRow = (String, String, f64);

/// The window's `run_summaries` rows, bounded by `ended_at`, optionally for
/// one action and one origin.
async fn summary_rows(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
    instance_id: Option<&str>,
) -> Result<Vec<SummaryRow>> {
    let cutoff = ts_cutoff(range);
    let mut sql =
        String::from("SELECT started_at, ended_at, cost_usd FROM run_summaries WHERE 1 = 1");
    if cutoff.is_some() {
        sql.push_str(" AND ended_at >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    if instance_id.is_some() {
        sql.push_str(" AND instance_id = ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, SummaryRow>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    if let Some(i) = instance_id {
        q = q.bind(i);
    }
    Ok(q.fetch_all(pool).await?)
}

/// A stored timestamp that must parse; a bad one is reported, never skipped.
fn parse_ts(ts: &str) -> Result<DateTime<chrono::FixedOffset>> {
    DateTime::parse_from_rfc3339(ts).map_err(|e| {
        crate::error::Error::Other(anyhow::anyhow!(
            "run_summaries holds a timestamp `{ts}` that does not parse: {e}"
        ))
    })
}

/// [`span_minutes`] over stored timestamps that must parse.
fn span_minutes_strict(started: &str, ended: &str) -> Result<f64> {
    let ms = (parse_ts(ended)?.timestamp_millis() - parse_ts(started)?.timestamp_millis()).max(0);
    Ok(ms as f64 / 60_000.0)
}

fn daily_from_summaries(rows: &[SummaryRow]) -> Result<Vec<DailyPoint>> {
    let mut days: BTreeMap<String, (f64, i64)> = BTreeMap::new();
    for (_, ended, cost) in rows {
        let date = parse_ts(ended)?.with_timezone(&Local).date_naive();
        let e = days.entry(date.to_string()).or_default();
        e.0 += cost;
        e.1 += 1;
    }
    Ok(days
        .into_iter()
        .map(|(date, (cost_usd, run_count))| DailyPoint {
            date,
            cost_usd,
            run_count,
        })
        .collect())
}

/// `daily` for `scope`. From `run_summaries` a "run" is one recorded attempt.
pub async fn daily_scoped(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
    scope: &Scope,
) -> Result<Vec<DailyPoint>> {
    match scope {
        Scope::Ledger => daily(pool, range, action).await,
        Scope::Summaries { instance_id } => {
            let rows = summary_rows(pool, range, action, instance_id.as_deref()).await?;
            daily_from_summaries(&rows)
        }
    }
}

/// `weekly` for `scope`.
pub async fn weekly_scoped(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
    scope: &Scope,
) -> Result<Vec<WeeklyPoint>> {
    Ok(weeks_of(daily_scoped(pool, range, action, scope).await?))
}

/// `by_weekday` for `scope`: spend by the local weekday an attempt ended,
/// attempts and minutes by the local weekday it started.
pub async fn by_weekday_scoped(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
    scope: &Scope,
) -> Result<Vec<WeekdayBucket>> {
    let Scope::Summaries { instance_id } = scope else {
        return by_weekday(pool, range, action).await;
    };
    let mut cost = [0.0_f64; 7];
    let mut runs = [0_i64; 7];
    let mut minutes = [0.0_f64; 7];
    for (started, ended, c) in summary_rows(pool, range, action, instance_id.as_deref()).await? {
        let ended_wd = parse_ts(&ended)?.with_timezone(&Local).weekday();
        cost[ended_wd.num_days_from_sunday() as usize] += c;
        let started_wd = parse_ts(&started)?.with_timezone(&Local).weekday();
        let i = started_wd.num_days_from_sunday() as usize;
        runs[i] += 1;
        minutes[i] += span_minutes_strict(&started, &ended)?;
    }
    Ok((0..7)
        .map(|wd| WeekdayBucket {
            weekday: wd,
            label: weekday_label(wd).to_string(),
            cost_usd: cost[wd as usize],
            run_count: runs[wd as usize],
            run_minutes: minutes[wd as usize],
        })
        .collect())
}

/// `by_hour` for `scope`: spend and attempts by the local hour an attempt
/// ended, starts by the local hour it started.
pub async fn by_hour_scoped(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
    scope: &Scope,
) -> Result<Vec<HourBucket>> {
    let Scope::Summaries { instance_id } = scope else {
        return by_hour(pool, range, action).await;
    };
    let mut cost = [0.0_f64; 24];
    let mut jobs = [0_i64; 24];
    let mut starts = [0_i64; 24];
    for (started, ended, c) in summary_rows(pool, range, action, instance_id.as_deref()).await? {
        let end_hour = parse_ts(&ended)?.with_timezone(&Local).hour() as usize;
        cost[end_hour] += c;
        jobs[end_hour] += 1;
        starts[parse_ts(&started)?.with_timezone(&Local).hour() as usize] += 1;
    }
    Ok((0..24)
        .map(|hour| HourBucket {
            hour,
            cost_usd: cost[hour as usize],
            job_count: jobs[hour as usize],
            run_starts: starts[hour as usize],
        })
        .collect())
}

/// `summary` for `scope`: spend, attempts and attempt minutes.
pub async fn summary_scoped(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
    scope: &Scope,
) -> Result<Summary> {
    let Scope::Summaries { instance_id } = scope else {
        return summary(pool, range, action).await;
    };
    let rows = summary_rows(pool, range, action, instance_id.as_deref()).await?;
    let mut total_run_minutes = 0.0;
    for (started, ended, _) in &rows {
        total_run_minutes += span_minutes_strict(started, ended)?;
    }
    Ok(Summary {
        range: range.as_param().to_string(),
        action: action.map(str::to_string),
        total_cost_usd: rows.iter().map(|r| r.2).sum(),
        total_runs: rows.len() as i64,
        total_run_minutes,
    })
}

/// SPEC-4.3.41 through SPEC-4.3.47: the "Claude plan usage" section backing [`ClaudeUsageReport`].
/// The chart reads every row in the window oldest first, so the SVG draws
/// left-to-right; the table re-queries the same window newest-first and caps
/// at 20, rather than reversing and slicing the chart's own rows, so a huge
/// window's chart cost is not doubled by also holding the sorted reverse.
pub async fn claude_usage(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<ClaudeUsageReport> {
    let cutoff = ts_cutoff(range);

    let mut sql = String::from(
        "SELECT ts, action, job_key, ok, timed_out, five_hour_utilization, seven_day_utilization \
         FROM claude_invocations WHERE 1 = 1",
    );
    if cutoff.is_some() {
        sql.push_str(" AND ts >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action = ?");
    }
    sql.push_str(" ORDER BY ts ASC");
    let sql = crate::db::q(pool, &sql).into_owned();
    #[allow(clippy::type_complexity)]
    let mut q = sqlx::query_as::<
        _,
        (
            String,
            String,
            Option<String>,
            i64,
            i64,
            Option<f64>,
            Option<f64>,
        ),
    >(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    let points: Vec<ClaudeUsagePoint> = q
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(
            |(ts, action, job_key, ok, timed_out, five_hour, seven_day)| ClaudeUsagePoint {
                ts,
                action,
                job_key,
                ok: ok != 0,
                timed_out: timed_out != 0,
                five_hour_utilization: five_hour,
                seven_day_utilization: seven_day,
            },
        )
        .collect();
    let missing_data_count = points.iter().filter(|p| p.has_no_rate_limit_data()).count();

    let mut recent_sql = String::from(
        "SELECT ts, action, job_key, ok, timed_out, five_hour_utilization, \
         seven_day_utilization, rate_limit_status, api_retries_json \
         FROM claude_invocations WHERE 1 = 1",
    );
    if cutoff.is_some() {
        recent_sql.push_str(" AND ts >= ?");
    }
    if action.is_some() {
        recent_sql.push_str(" AND action = ?");
    }
    recent_sql.push_str(" ORDER BY ts DESC LIMIT 20");
    let recent_sql = crate::db::q(pool, &recent_sql).into_owned();
    #[allow(clippy::type_complexity)]
    let mut rq = sqlx::query_as::<
        _,
        (
            String,
            String,
            Option<String>,
            i64,
            i64,
            Option<f64>,
            Option<f64>,
            Option<String>,
            Option<String>,
        ),
    >(sqlx::AssertSqlSafe(recent_sql.as_str()));
    if let Some(c) = &cutoff {
        rq = rq.bind(c);
    }
    if let Some(a) = action {
        rq = rq.bind(a);
    }
    let recent = rq
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(
            |(ts, action, job_key, ok, timed_out, five_hour, seven_day, status, retries_json)| {
                let api_retries = retries_json
                    .and_then(|j| serde_json::from_str::<BTreeMap<String, u64>>(&j).ok())
                    .map(|m| m.values().sum())
                    .unwrap_or(0);
                RecentInvocation {
                    ts,
                    action,
                    job_key,
                    ok: ok != 0,
                    timed_out: timed_out != 0,
                    five_hour_utilization: five_hour,
                    seven_day_utilization: seven_day,
                    rate_limit_status: status,
                    api_retries,
                }
            },
        )
        .collect();

    Ok(ClaudeUsageReport {
        points,
        missing_data_count,
        recent,
    })
}

/// SPEC-3.14.2 and SPEC-3.14.8: attempts counted by `(stage,
/// outcome)` straight from `job_outcomes`, so "succeeded on the first try" is
/// a query and not a re-derivation from `attempt_steps`.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct StageOutcomeCount {
    pub stage: String,
    pub outcome: String,
    pub count: i64,
}

/// SPEC-3.14.8: attempt counts by stage and outcome over the window.
/// A row with a NULL stage or outcome (it cannot exist after the backfill
/// migration) is an error, never silently bucketed.
pub async fn attempts_by_outcome(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<Vec<StageOutcomeCount>> {
    let cutoff = ts_cutoff(range);
    let mut sql =
        String::from("SELECT stage, outcome, COUNT(*) FROM job_outcomes WHERE attempt_counted = 1");
    if cutoff.is_some() {
        sql.push_str(" AND ts >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    sql.push_str(" GROUP BY stage, outcome ORDER BY stage, outcome");
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, (String, String, i64)>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    Ok(q.fetch_all(pool)
        .await?
        .into_iter()
        .map(|(stage, outcome, count)| StageOutcomeCount {
            stage,
            outcome,
            count,
        })
        .collect())
}

/// SPEC-4.3.48 through SPEC-4.3.56: one `kind`'s total duration over the window.
#[derive(Debug, Serialize)]
pub struct KindDuration {
    pub kind: String,
    pub seconds: f64,
}

/// SPEC-4.3.48 through SPEC-4.3.56: one `check` sub-step `label`'s total duration + occurrence
/// count over the window.
#[derive(Debug, Serialize)]
pub struct CheckLabelDuration {
    pub label: String,
    pub seconds: f64,
    pub count: i64,
}

/// SPEC-4.3.48 through SPEC-4.3.56 "where the time goes": the two series (time by
/// `kind`, and the `check` breakdown by `label`), plus the count of attempts
/// in the window with no `attempt_steps` rows at all. That count is reported
/// as its own figure, never folded into the series as a zero (an attempt with
/// no step data recorded nothing, which is not the same as an attempt whose
/// steps summed to zero seconds).
#[derive(Debug, Default, Serialize)]
pub struct StepTimingReport {
    pub time_by_kind: Vec<KindDuration>,
    pub checks: Vec<CheckLabelDuration>,
    pub attempts_with_no_step_data: i64,
}

/// SPEC-4.3.72: one recorded step of a run, for the run detail's step timing.
#[derive(Debug, Clone, PartialEq)]
pub struct RunStep {
    pub job_key: String,
    pub attempt: i64,
    pub kind: String,
    pub label: String,
    pub secs: u64,
    pub ok: bool,
}

/// Every recorded step of one run, in job and step order.
pub async fn run_steps(pool: &DbPool, run_id: i64) -> Result<Vec<RunStep>> {
    let sql = crate::db::q(
        pool,
        "SELECT job_key, attempt, kind, label, started_at, ended_at, ok FROM attempt_steps \
         WHERE run_id = ? ORDER BY job_key, attempt, seq",
    )
    .into_owned();
    let rows = sqlx::query_as::<_, (String, i64, String, String, String, String, i64)>(
        sqlx::AssertSqlSafe(sql.as_str()),
    )
    .bind(run_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(job_key, attempt, kind, label, started, ended, ok)| RunStep {
                job_key,
                attempt,
                kind,
                label,
                secs: span_minutes(&started, &ended).map_or(0, |m| (m * 60.0).round() as u64),
                ok: ok != 0,
            },
        )
        .collect())
}

/// `(kind, label, started_at, ended_at)` rows from `attempt_steps` over the
/// window, optionally filtered to one action.
async fn attempt_step_rows(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<Vec<(String, String, String, String)>> {
    let cutoff = ts_cutoff(range);
    let mut sql =
        String::from("SELECT kind, label, started_at, ended_at FROM attempt_steps WHERE 1 = 1");
    if cutoff.is_some() {
        sql.push_str(" AND started_at >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q =
        sqlx::query_as::<_, (String, String, String, String)>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    Ok(q.fetch_all(pool).await?)
}

/// SPEC-4.3.48 through SPEC-4.3.56: time-by-kind + checks series, plus the
/// "no step data" count (older attempts recorded before this feature shipped,
/// or an attempt whose step writes all failed, never shown as zero).
pub async fn step_timing(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<StepTimingReport> {
    let mut by_kind: BTreeMap<String, f64> = BTreeMap::new();
    let mut by_check_label: BTreeMap<String, (f64, i64)> = BTreeMap::new();
    for (kind, label, started, ended) in attempt_step_rows(pool, range, action).await? {
        let Some(minutes) = span_minutes(&started, &ended) else {
            continue;
        };
        let seconds = minutes * 60.0;
        *by_kind.entry(kind.clone()).or_default() += seconds;
        if kind == "check" {
            let e = by_check_label.entry(label).or_default();
            e.0 += seconds;
            e.1 += 1;
        }
    }

    let cutoff = ts_cutoff(range);
    let mut total_sql = String::from("SELECT COUNT(*) FROM job_outcomes WHERE attempt_counted = 1");
    if cutoff.is_some() {
        total_sql.push_str(" AND ts >= ?");
    }
    if action.is_some() {
        total_sql.push_str(" AND action_name = ?");
    }
    let total_sql = crate::db::q(pool, &total_sql).into_owned();
    let mut tq = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(total_sql.as_str()));
    if let Some(c) = &cutoff {
        tq = tq.bind(c);
    }
    if let Some(a) = action {
        tq = tq.bind(a);
    }
    let total_attempts: i64 = tq.fetch_one(pool).await?;

    let mut with_steps_sql = String::from(
        "SELECT COUNT(DISTINCT action_name || '|' || job_key || '|' || attempt) \
         FROM attempt_steps WHERE 1 = 1",
    );
    if cutoff.is_some() {
        with_steps_sql.push_str(" AND started_at >= ?");
    }
    if action.is_some() {
        with_steps_sql.push_str(" AND action_name = ?");
    }
    let with_steps_sql = crate::db::q(pool, &with_steps_sql).into_owned();
    let mut wq = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(with_steps_sql.as_str()));
    if let Some(c) = &cutoff {
        wq = wq.bind(c);
    }
    if let Some(a) = action {
        wq = wq.bind(a);
    }
    let attempts_with_steps: i64 = wq.fetch_one(pool).await?;

    Ok(StepTimingReport {
        time_by_kind: by_kind
            .into_iter()
            .map(|(kind, seconds)| KindDuration { kind, seconds })
            .collect(),
        checks: by_check_label
            .into_iter()
            .map(|(label, (seconds, count))| CheckLabelDuration {
                label,
                seconds,
                count,
            })
            .collect(),
        attempts_with_no_step_data: (total_attempts - attempts_with_steps).max(0),
    })
}

// ---- SPEC-4.3.48 through SPEC-4.3.56: stages, Postgres, funnel, failure causes ---------------

/// Nearest-rank percentile of `sorted` (ascending), `p` in `0..=100`.
/// `None` for an empty slice: no data is not a zero.
fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil().max(1.0) as usize;
    sorted.get(rank - 1).copied()
}

/// The shared statistics helper SPEC-4.3.48 through SPEC-4.3.56 names: count, median, 95th
/// percentile and maximum of `values` (seconds).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Stats {
    pub count: usize,
    pub median_seconds: Option<f64>,
    pub p95_seconds: Option<f64>,
    pub max_seconds: Option<f64>,
}

fn stats(mut values: Vec<f64>) -> Stats {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    Stats {
        count: values.len(),
        median_seconds: percentile(&values, 50.0),
        p95_seconds: percentile(&values, 95.0),
        max_seconds: values.last().copied(),
    }
}

/// Counted attempts in the window with no `attempt_steps` rows at all
/// (SPEC-4.3.48 through SPEC-4.3.56 "no step data"): shown as its own figure on every series,
/// never folded in as zero seconds.
async fn attempts_without_steps(pool: &DbPool, range: Range, action: Option<&str>) -> Result<i64> {
    let cutoff = ts_cutoff(range);
    let mut total_sql = String::from("SELECT COUNT(*) FROM job_outcomes WHERE attempt_counted = 1");
    let mut with_sql = String::from(
        "SELECT COUNT(DISTINCT action_name || '|' || job_key || '|' || attempt) \
         FROM attempt_steps WHERE 1 = 1",
    );
    if cutoff.is_some() {
        total_sql.push_str(" AND ts >= ?");
        with_sql.push_str(" AND started_at >= ?");
    }
    if action.is_some() {
        total_sql.push_str(" AND action_name = ?");
        with_sql.push_str(" AND action_name = ?");
    }
    let mut counts = [0_i64; 2];
    for (i, sql) in [total_sql, with_sql].iter().enumerate() {
        let sql = crate::db::q(pool, sql).into_owned();
        let mut q = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.as_str()));
        if let Some(c) = &cutoff {
            q = q.bind(c);
        }
        if let Some(a) = action {
            q = q.bind(a);
        }
        counts[i] = q.fetch_one(pool).await?;
    }
    Ok((counts[0] - counts[1]).max(0))
}

/// SPEC-3.14.2: the closed stage set, in report order.
pub const STAGES: &[&str] = &[
    "initial",
    "retry-2",
    "retry-3",
    "ci-remediation",
    "conflict-resolution",
    "review",
    "final",
];

/// SPEC-4.3.48 through SPEC-4.3.56 stages series: one row per stage.
#[derive(Debug, Serialize, PartialEq)]
pub struct StageStats {
    pub stage: String,
    #[serde(flatten)]
    pub stats: Stats,
}

#[derive(Debug, Default, Serialize)]
pub struct StageReport {
    pub stages: Vec<StageStats>,
    pub attempts_with_no_step_data: i64,
}

/// `(action_name, job_key, attempt, stage, started_at, ended_at)` step rows.
async fn stage_step_rows(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<Vec<(String, String, i64, String, String, String)>> {
    let cutoff = ts_cutoff(range);
    let mut sql = String::from(
        "SELECT action_name, job_key, attempt, stage, started_at, ended_at FROM attempt_steps WHERE 1 = 1",
    );
    if cutoff.is_some() {
        sql.push_str(" AND started_at >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, (String, String, i64, String, String, String)>(
        sqlx::AssertSqlSafe(sql.as_str()),
    );
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    Ok(q.fetch_all(pool).await?)
}

/// SPEC-4.3.48 through SPEC-4.3.56: duration per stage (count, median, 95th percentile), one
/// duration per `(action, job, attempt, stage)` summed from its steps. Always
/// returns every stage of [`STAGES`], a stage with no attempts having a zero
/// count and no statistics (absent, not zero seconds).
pub async fn stages(pool: &DbPool, range: Range, action: Option<&str>) -> Result<StageReport> {
    let mut per_attempt: BTreeMap<(String, String, i64, String), f64> = BTreeMap::new();
    for (a, k, attempt, stage, started, ended) in stage_step_rows(pool, range, action).await? {
        let Some(minutes) = span_minutes(&started, &ended) else {
            return Err(crate::error::Error::Other(anyhow::anyhow!(
                "attempt_steps row for {a}/{k} attempt {attempt} has an unparseable timestamp ({started:?} / {ended:?})"
            )));
        };
        *per_attempt.entry((a, k, attempt, stage)).or_default() += minutes * 60.0;
    }
    let mut by_stage: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for ((_, _, _, stage), secs) in per_attempt {
        by_stage.entry(stage).or_default().push(secs);
    }
    // A stage outside the closed set is a data defect: surface it.
    if let Some(unknown) = by_stage.keys().find(|k| !STAGES.contains(&k.as_str())) {
        return Err(crate::error::Error::Other(anyhow::anyhow!(
            "attempt_steps holds a stage outside the SPEC-3.14.1 through SPEC-3.14.9 closed set: {unknown:?}"
        )));
    }
    let stages = STAGES
        .iter()
        .map(|st| StageStats {
            stage: (*st).to_string(),
            stats: stats(by_stage.remove(*st).unwrap_or_default()),
        })
        .collect();
    Ok(StageReport {
        stages,
        attempts_with_no_step_data: attempts_without_steps(pool, range, action).await?,
    })
}

/// SPEC-4.3.48 through SPEC-4.3.56 Postgres series.
#[derive(Debug, Default, Serialize)]
pub struct PostgresReport {
    /// Attempts that started a Postgres container.
    pub starts: usize,
    /// Starts that became healthy.
    pub healthy: usize,
    /// Starts that never became healthy.
    pub never_healthy: usize,
    /// Time from start to healthy, over the healthy starts.
    pub time_to_healthy: Option<Stats>,
    /// The probe's last error from the most recent start that never became
    /// healthy; `None` when there was no such start.
    pub last_failure_cause: Option<String>,
    pub attempts_with_no_step_data: i64,
}

/// SPEC-4.3.48 through SPEC-4.3.56: time from Postgres start to healthy (median, 95th percentile,
/// maximum), the count of starts that never became healthy and the cause of
/// the last such failure.
pub async fn postgres(pool: &DbPool, range: Range, action: Option<&str>) -> Result<PostgresReport> {
    let cutoff = ts_cutoff(range);
    let mut sql = String::from(
        "SELECT action_name, job_key, attempt, kind, started_at, ended_at, ok, detail \
         FROM attempt_steps WHERE kind IN ('postgres_start', 'postgres_healthy')",
    );
    if cutoff.is_some() {
        sql.push_str(" AND started_at >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    sql.push_str(" ORDER BY started_at");
    let sql = crate::db::q(pool, &sql).into_owned();
    type Row = (
        String,
        String,
        i64,
        String,
        String,
        String,
        i64,
        Option<String>,
    );
    let mut q = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    let rows = q.fetch_all(pool).await?;

    struct Start {
        started: String,
        healthy_end: Option<String>,
        failure: Option<Option<String>>,
    }
    let mut by_attempt: BTreeMap<(String, String, i64), Start> = BTreeMap::new();
    for (a, k, attempt, kind, started, ended, ok, detail) in rows {
        let e = by_attempt.entry((a, k, attempt)).or_insert(Start {
            started: started.clone(),
            healthy_end: None,
            failure: None,
        });
        if kind == "postgres_start" {
            e.started = started;
        } else if ok != 0 {
            e.healthy_end = Some(ended);
        } else {
            e.failure = Some(detail);
        }
    }
    let mut times = Vec::new();
    let mut never = 0usize;
    let mut last_failure_cause = None;
    let starts = by_attempt.len();
    for (_, st) in by_attempt {
        match st.healthy_end {
            Some(end) => {
                let m = span_minutes(&st.started, &end).ok_or_else(|| {
                    crate::error::Error::Other(anyhow::anyhow!(
                        "postgres step timestamps do not parse ({:?} / {end:?})",
                        st.started
                    ))
                })?;
                times.push(m * 60.0);
            }
            None => {
                never += 1;
                last_failure_cause = Some(
                    st.failure
                        .flatten()
                        .unwrap_or_else(|| "no cause recorded".to_string()),
                );
            }
        }
    }
    Ok(PostgresReport {
        starts,
        healthy: times.len(),
        never_healthy: never,
        time_to_healthy: (!times.is_empty()).then(|| stats(times)),
        last_failure_cause,
        attempts_with_no_step_data: attempts_without_steps(pool, range, action).await?,
    })
}

/// SPEC-3.14.8: seconds after an issue's last attempt before a
/// non-terminal outcome counts as "never finished".
pub const NEVER_FINISHED_AFTER_SECS: i64 = 300;

/// One attempt, as the funnel and failure causes read it.
#[derive(Debug, Clone)]
pub struct AttemptRow {
    pub run_id: i64,
    pub action_name: String,
    pub job_key: String,
    pub attempt: i64,
    pub ts: DateTime<Utc>,
    pub outcome: String,
    pub timed_out: bool,
    pub summary: Option<String>,
}

async fn attempt_rows(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<Vec<AttemptRow>> {
    let cutoff = ts_cutoff(range);
    let mut sql = String::from(
        "SELECT run_id, action_name, job_key, attempt, ts, outcome, timed_out, summary \
         FROM job_outcomes WHERE attempt_counted = 1",
    );
    if cutoff.is_some() {
        sql.push_str(" AND ts >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    sql.push_str(" ORDER BY action_name, job_key, attempt");
    let sql = crate::db::q(pool, &sql).into_owned();
    type Row = (
        i64,
        String,
        String,
        i64,
        String,
        Option<String>,
        i64,
        Option<String>,
    );
    let mut q = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    q.fetch_all(pool)
        .await?
        .into_iter()
        .map(|(run_id, action_name, job_key, attempt, ts, outcome, timed_out, summary)| {
            let parsed = DateTime::parse_from_rfc3339(&ts)
                .map_err(|e| {
                    crate::error::Error::Other(anyhow::anyhow!(
                        "job_outcomes row for {action_name}/{job_key} attempt {attempt} has a bad ts {ts:?}: {e}"
                    ))
                })?
                .with_timezone(&Utc);
            Ok(AttemptRow {
                run_id,
                action_name,
                job_key,
                attempt,
                ts: parsed,
                // A NULL outcome (cannot exist after the backfill) is kept
                // as an unrecognised value so it shows up as a funnel mismatch.
                outcome: outcome.unwrap_or_else(|| "(null)".to_string()),
                timed_out: timed_out != 0,
                summary,
            })
        })
        .collect()
}

/// SPEC-4.3.48 through SPEC-4.3.56 funnel: where the issues in range ended up.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct FunnelCounts {
    pub first_attempt: usize,
    pub second_attempt: usize,
    pub third_attempt: usize,
    pub needs_review: usize,
    pub failed: usize,
    pub never_finished: usize,
    /// Issues whose last attempt re-queued less than
    /// [`NEVER_FINISHED_AFTER_SECS`] ago: still in flight, neither finished nor
    /// "never finished" yet.
    pub in_progress: usize,
    /// Issues whose last outcome is not in the closed set: counted nowhere, so
    /// they surface as a mismatch.
    pub unclassified: usize,
}

impl FunnelCounts {
    fn classified(&self) -> usize {
        self.first_attempt
            + self.second_attempt
            + self.third_attempt
            + self.needs_review
            + self.failed
            + self.never_finished
            + self.in_progress
    }
}

/// Fold attempts (ordered by action, job, attempt) into the funnel. An issue's
/// terminal outcome is its last attempt's, unless that is `queued`.
pub fn fold_funnel(rows: &[AttemptRow], now: DateTime<Utc>) -> FunnelCounts {
    let mut c = FunnelCounts::default();
    let mut i = 0;
    while i < rows.len() {
        let mut j = i;
        while j < rows.len()
            && rows[j].action_name == rows[i].action_name
            && rows[j].job_key == rows[i].job_key
        {
            j += 1;
        }
        let last = &rows[j - 1];
        match last.outcome.as_str() {
            "success" | "code_review" | "no_code_change" => match last.attempt {
                ..=1 => c.first_attempt += 1,
                2 => c.second_attempt += 1,
                _ => c.third_attempt += 1,
            },
            "needs_review" => c.needs_review += 1,
            "failed" => c.failed += 1,
            "queued" => {
                if (now - last.ts).num_seconds() > NEVER_FINISHED_AFTER_SECS {
                    c.never_finished += 1;
                } else {
                    c.in_progress += 1;
                }
            }
            _ => c.unclassified += 1,
        }
        i = j;
    }
    c
}

#[derive(Debug, Serialize)]
pub struct FunnelReport {
    #[serde(flatten)]
    pub counts: FunnelCounts,
    /// Distinct issues with a counted attempt in the window, counted by SQL
    /// independently of the fold above.
    pub issues_in_range: i64,
    /// `Some` when the buckets do not sum to `issues_in_range`; names the
    /// difference. Rendered as an error banner.
    pub mismatch: Option<String>,
    pub attempts_with_no_step_data: i64,
}

/// SPEC-4.3.48 through SPEC-4.3.56 funnel series.
pub async fn funnel(pool: &DbPool, range: Range, action: Option<&str>) -> Result<FunnelReport> {
    let rows = attempt_rows(pool, range, action).await?;
    let counts = fold_funnel(&rows, Utc::now());

    let cutoff = ts_cutoff(range);
    let mut sql = String::from(
        "SELECT COUNT(DISTINCT action_name || '|' || job_key) FROM job_outcomes WHERE attempt_counted = 1",
    );
    if cutoff.is_some() {
        sql.push_str(" AND ts >= ?");
    }
    if action.is_some() {
        sql.push_str(" AND action_name = ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    if let Some(a) = action {
        q = q.bind(a);
    }
    let issues_in_range = q.fetch_one(pool).await?;
    let sum = counts.classified() as i64;
    let mismatch = (sum != issues_in_range).then(|| {
        format!(
            "the funnel buckets sum to {sum} but {issues_in_range} issues are in range (difference {}; {} with an unrecognised outcome)",
            issues_in_range - sum,
            counts.unclassified
        )
    });
    Ok(FunnelReport {
        counts,
        issues_in_range,
        mismatch,
        attempts_with_no_step_data: attempts_without_steps(pool, range, action).await?,
    })
}

/// SPEC-4.3.48 through SPEC-4.3.56: the closed failure-cause set.
pub const FAILURE_CAUSES: &[&str] = &[
    "test",
    "compile",
    "fmt-lint",
    "timeout",
    "push-diverged",
    "hook",
    "ci-infrastructure",
    "review-no-verdict",
    "other",
];

/// SPEC-4.3.48 through SPEC-4.3.56: classify one failed attempt into [`FAILURE_CAUSES`] from its
/// timeout flag and recorded summary. `other` is the explicit bucket for
/// everything that matches no rule; it is shown, never merged elsewhere.
pub fn classify_failure_cause(timed_out: bool, summary: &str) -> &'static str {
    let s = summary.to_lowercase();
    let has = |needles: &[&str]| needles.iter().any(|n| s.contains(n));
    if timed_out {
        "timeout"
    } else if has(&["diverged", "non-fast-forward"]) {
        "push-diverged"
    } else if has(&["no verdict", "gave no verdict"]) {
        "review-no-verdict"
    } else if has(&["hook"]) {
        "hook"
    } else if has(&["rustfmt", "cargo fmt", "clippy", "lint"]) {
        "fmt-lint"
    } else if has(&[
        "could not compile",
        "compilation",
        "error[e",
        "failed to compile",
    ]) {
        "compile"
    } else if has(&[
        "test result: failed",
        "tests failed",
        "failing test",
        "test failed",
    ]) {
        "test"
    } else {
        "other"
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct CauseCount {
    pub cause: &'static str,
    pub count: usize,
}

/// A failed attempt, linkable to its run page.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct AttemptRef {
    pub run_id: i64,
    pub job_key: String,
    pub attempt: i64,
}

#[derive(Debug, Serialize)]
pub struct FailureCauseReport {
    /// Every cause of [`FAILURE_CAUSES`], in order, zero counts included.
    pub causes: Vec<CauseCount>,
    /// The attempts behind a non-zero `other` count (newest 50).
    pub other_attempts: Vec<AttemptRef>,
    /// `Some` when the `ci-infrastructure` count could not honour the `action`
    /// filter (CI failures belong to no action).
    pub ci_infrastructure_note: Option<String>,
    pub attempts_with_no_step_data: i64,
}

/// SPEC-4.3.48 through SPEC-4.3.56 failure-causes series: failed attempts by closed category, plus
/// the infrastructure CI failures `triage` stored with a kind (SPEC-3.12.9).
pub async fn failure_causes(
    pool: &DbPool,
    range: Range,
    action: Option<&str>,
) -> Result<FailureCauseReport> {
    let rows = attempt_rows(pool, range, action).await?;
    let mut counts: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut other_attempts = Vec::new();
    for r in rows.iter().filter(|r| {
        r.timed_out || matches!(r.outcome.as_str(), "failed" | "queued" | "needs_review")
    }) {
        let cause = classify_failure_cause(r.timed_out, r.summary.as_deref().unwrap_or(""));
        *counts.entry(cause).or_default() += 1;
        if cause == "other" {
            other_attempts.push(AttemptRef {
                run_id: r.run_id,
                job_key: r.job_key.clone(),
                attempt: r.attempt,
            });
        }
    }
    other_attempts.reverse();
    other_attempts.truncate(50);

    let cutoff = ts_cutoff(range);
    let mut sql = String::from("SELECT COUNT(*) FROM ci_failures WHERE infra_kind IS NOT NULL");
    if cutoff.is_some() {
        sql.push_str(" AND created_at >= ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    let ci_infra = q.fetch_one(pool).await? as usize;
    let ci_infrastructure_note = action.map(|_| {
        "CI infrastructure failures belong to no action, so this count ignores the action filter"
            .to_string()
    });
    *counts.entry("ci-infrastructure").or_default() += ci_infra;

    Ok(FailureCauseReport {
        causes: FAILURE_CAUSES
            .iter()
            .map(|c| CauseCount {
                cause: c,
                count: counts.get(c).copied().unwrap_or(0),
            })
            .collect(),
        other_attempts,
        ci_infrastructure_note,
        attempts_with_no_step_data: attempts_without_steps(pool, range, action).await?,
    })
}

// ---- SPEC-4.3.57 through SPEC-4.3.61: in flight and recent averages --------------------------

/// SPEC-4.3.57 through SPEC-4.3.61: the fraction of the session timeout past which an in-flight
/// job is highlighted as at risk.
pub const AT_RISK_FRACTION: f64 = 0.8;

/// One job in flight (`run_inflight_jobs`).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct InflightJob {
    pub run_id: i64,
    pub action: String,
    pub job_key: String,
    /// SPEC-4.3.79: the attempt in progress, for the job-stream link.
    pub attempt: u32,
    pub stage: String,
    /// The latest recorded step (`kind` / `label`), `None` while no step of
    /// the attempt has been written yet.
    pub current_step: Option<String>,
    /// SPEC-4.3.79: every recorded step of the attempt, oldest first.
    pub steps: Vec<InflightStep>,
    pub elapsed_secs: i64,
    /// The median of the last 20 completed attempts of the same action and
    /// stage; `None` reads "no history" (fewer than 3).
    pub median_secs: Option<i64>,
    pub timeout_secs: Option<u64>,
    pub over_median: bool,
    pub at_risk: bool,
}

/// SPEC-4.3.79: one recorded step of an in-flight attempt.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct InflightStep {
    pub kind: String,
    pub label: String,
    pub secs: i64,
    pub ok: bool,
}

/// SPEC-4.3.57 through SPEC-4.3.61: highlight flags for one job. Pure, so the rule is tested alone.
pub fn highlight(
    elapsed_secs: i64,
    median_secs: Option<i64>,
    timeout_secs: Option<u64>,
) -> (bool, bool) {
    let over_median = median_secs.is_some_and(|m| elapsed_secs > m);
    let at_risk = timeout_secs.is_some_and(|t| elapsed_secs as f64 > AT_RISK_FRACTION * t as f64);
    (over_median, at_risk)
}

/// SPEC-4.3.57 through SPEC-4.3.61: every job in flight with its stage, current step, elapsed time
/// and the median of recent completed attempts. `timeout_for` gives an
/// action's session timeout, `None` when it cannot be resolved (no at-risk
/// highlight then; the caller logs why).
pub async fn inflight_jobs(
    pool: &DbPool,
    now: DateTime<Utc>,
    timeout_for: &(dyn Fn(&str) -> Option<u64> + Sync),
) -> Result<Vec<InflightJob>> {
    let sql = crate::db::q(
        pool,
        "SELECT r.id, r.action_name, COALESCE(j.started_at, r.started_at), j.job_key \
         FROM run_inflight_jobs j JOIN runs r ON r.id = j.run_id ORDER BY r.started_at",
    )
    .into_owned();
    let rows: Vec<(i64, String, String, String)> =
        sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(pool)
            .await?;
    let mut out = Vec::new();
    // SPEC-4.3.57: elapsed counts from the job's own start in the run; a row
    // written before `started_at` existed falls back to the run's start.
    for (run_id, action, job_started, job_key) in rows {
        let attempts = crate::state::attempts_get(pool, &action, &job_key).await?;
        let latest_sql = crate::db::q(
            pool,
            "SELECT stage, kind, label, started_at FROM attempt_steps \
             WHERE action_name = ? AND job_key = ? AND attempt = ? ORDER BY seq DESC LIMIT 1",
        )
        .into_owned();
        let latest: Option<(String, String, String, String)> =
            sqlx::query_as(sqlx::AssertSqlSafe(latest_sql.as_str()))
                .bind(&action)
                .bind(&job_key)
                .bind(i64::from(attempts) + 1)
                .fetch_optional(pool)
                .await?;
        let (stage, current_step) = match latest {
            Some((stage, kind, label, _)) => (stage, Some(format!("{kind} / {label}"))),
            None => (
                crate::attempt_steps::stage_for_attempt(attempts + 1).to_string(),
                None,
            ),
        };
        let started = DateTime::parse_from_rfc3339(&job_started)
            .map_err(|e| {
                crate::error::Error::Other(anyhow::anyhow!(
                    "job {job_key} of run {run_id} has a bad started_at {job_started:?}: {e}"
                ))
            })?
            .with_timezone(&Utc);
        let elapsed_secs = (now - started).num_seconds().max(0);
        let median_secs = match crate::state::recent_attempt_durations_ms(pool, &action, &stage)
            .await
            .map(|d| crate::state::median_duration(&d))?
        {
            crate::state::ExpectedDuration::Median(d) => Some(d.as_secs() as i64),
            crate::state::ExpectedDuration::NoHistory
            | crate::state::ExpectedDuration::Unavailable => None,
        };
        let timeout_secs = timeout_for(&action);
        let (over_median, at_risk) = highlight(elapsed_secs, median_secs, timeout_secs);
        let steps_sql = crate::db::q(
            pool,
            "SELECT kind, label, started_at, ended_at, ok FROM attempt_steps \
             WHERE action_name = ? AND job_key = ? AND attempt = ? ORDER BY seq",
        )
        .into_owned();
        let rows: Vec<(String, String, String, String, i64)> =
            sqlx::query_as(sqlx::AssertSqlSafe(steps_sql.as_str()))
                .bind(&action)
                .bind(&job_key)
                .bind(i64::from(attempts) + 1)
                .fetch_all(pool)
                .await?;
        let steps = rows
            .into_iter()
            .map(|(kind, label, a, b, ok)| {
                let secs = match (
                    DateTime::parse_from_rfc3339(&a),
                    DateTime::parse_from_rfc3339(&b),
                ) {
                    (Ok(a), Ok(b)) => (b - a).num_seconds().max(0),
                    _ => 0,
                };
                InflightStep {
                    kind,
                    label,
                    secs,
                    ok: ok != 0,
                }
            })
            .collect();
        out.push(InflightJob {
            run_id,
            action,
            job_key,
            attempt: attempts + 1,
            stage,
            current_step,
            steps,
            elapsed_secs,
            median_secs,
            timeout_secs,
            over_median,
            at_risk,
        });
    }
    Ok(out)
}

/// SPEC-4.3.57 through SPEC-4.3.61: mean attempt duration for one action.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ActionMean {
    pub action: String,
    pub attempts: usize,
    pub mean_seconds: f64,
}

/// SPEC-4.3.57 through SPEC-4.3.61: mean attempt duration by action over the window, from attempts
/// that recorded a duration. Sorted by action name.
pub async fn mean_attempt_duration_by_action(
    pool: &DbPool,
    range: Range,
) -> Result<Vec<ActionMean>> {
    let cutoff = ts_cutoff(range);
    let mut sql = String::from(
        "SELECT action_name, duration_ms FROM job_outcomes WHERE attempt_counted = 1 AND duration_ms > 0",
    );
    if cutoff.is_some() {
        sql.push_str(" AND ts >= ?");
    }
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query_as::<_, (String, i64)>(sqlx::AssertSqlSafe(sql.as_str()));
    if let Some(c) = &cutoff {
        q = q.bind(c);
    }
    let mut by_action: BTreeMap<String, (usize, i64)> = BTreeMap::new();
    for (action, ms) in q.fetch_all(pool).await? {
        let e = by_action.entry(action).or_default();
        e.0 += 1;
        e.1 += ms;
    }
    Ok(by_action
        .into_iter()
        .map(|(action, (n, total))| ActionMean {
            action,
            attempts: n,
            mean_seconds: total as f64 / n as f64 / 1000.0,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{self, JobOutcome};
    use chrono::FixedOffset;

    async fn mem_pool() -> DbPool {
        crate::db::test_pool().await
    }

    /// Insert one `job_outcomes` row for the funnel and failure-cause tests.
    #[allow(clippy::too_many_arguments)]
    async fn seed_attempt(
        pool: &DbPool,
        run_id: i64,
        action: &str,
        key: &str,
        attempt: u32,
        stage: &str,
        outcome: &str,
        timed_out: bool,
        summary: Option<&str>,
    ) {
        state::job_outcome_insert(
            pool,
            &JobOutcome {
                run_id,
                action_name: action,
                job_key: key,
                attempt,
                ok: matches!(outcome, "success" | "code_review"),
                claude_ran: true,
                claude_ok: true,
                claude_cost_usd: 0.0,
                attempt_counted: true,
                summary,
                stream_log_path: None,
                duration_ms: 1000,
                timed_out,
                stage,
                outcome,
            },
        )
        .await
        .unwrap();
    }

    /// The funnel buckets sum to the issue count, and a seeded
    /// unrecognised outcome shows the mismatch banner text.
    #[tokio::test]
    async fn funnel_buckets_sum_to_the_issue_count_and_a_mismatch_is_named() {
        let pool = mem_pool().await;
        let run = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        seed_attempt(
            &pool,
            run,
            "alpha",
            "F-1",
            1,
            "initial",
            "code_review",
            false,
            None,
        )
        .await;
        seed_attempt(
            &pool,
            run,
            "alpha",
            "F-2",
            1,
            "initial",
            "queued",
            false,
            Some("x"),
        )
        .await;
        seed_attempt(
            &pool,
            run,
            "alpha",
            "F-2",
            2,
            "retry-2",
            "code_review",
            false,
            None,
        )
        .await;
        seed_attempt(
            &pool,
            run,
            "alpha",
            "F-3",
            1,
            "initial",
            "needs_review",
            false,
            None,
        )
        .await;
        seed_attempt(
            &pool,
            run,
            "alpha",
            "F-4",
            1,
            "initial",
            "failed",
            false,
            Some("boom"),
        )
        .await;
        let f = funnel(&pool, Range::All, None).await.unwrap();
        assert_eq!(f.counts.first_attempt, 1);
        assert_eq!(f.counts.second_attempt, 1);
        assert_eq!(f.counts.needs_review, 1);
        assert_eq!(f.counts.failed, 1);
        assert_eq!(f.issues_in_range, 4);
        assert!(f.mismatch.is_none(), "{:?}", f.mismatch);

        // A row whose outcome is outside the closed set is bucketed nowhere.
        seed_attempt(
            &pool, run, "alpha", "F-5", 1, "initial", "mystery", false, None,
        )
        .await;
        let f = funnel(&pool, Range::All, None).await.unwrap();
        let banner = f.mismatch.expect("a seeded mismatch shows the banner");
        assert!(banner.contains("sum to 4 but 5 issues"), "{banner}");
        assert!(banner.contains("difference 1"), "{banner}");
    }

    #[test]
    fn a_requeued_issue_is_never_finished_only_after_300_seconds() {
        let at = |secs: i64| Utc::now() - Duration::seconds(secs);
        let row = |ts: DateTime<Utc>| AttemptRow {
            run_id: 1,
            action_name: "alpha".into(),
            job_key: "K-1".into(),
            attempt: 1,
            ts,
            outcome: "queued".into(),
            timed_out: false,
            summary: None,
        };
        let fresh = fold_funnel(&[row(at(10))], Utc::now());
        assert_eq!((fresh.in_progress, fresh.never_finished), (1, 0));
        let stale = fold_funnel(&[row(at(400))], Utc::now());
        assert_eq!((stale.in_progress, stale.never_finished), (0, 1));
    }

    /// Each cause lands in its bucket and `other` stays its own.
    #[tokio::test]
    async fn each_failure_cause_lands_in_its_own_bucket() {
        let pool = mem_pool().await;
        let run = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        let cases: [(&str, bool, &str); 8] = [
            ("test", false, "test result: FAILED. 1 failed"),
            ("compile", false, "error: could not compile `x`"),
            ("fmt-lint", false, "cargo clippy reported warnings"),
            ("timeout", true, "run hit its limit"),
            ("push-diverged", false, "remote branch diverged"),
            ("hook", false, "the pre-push hook rejected the push"),
            ("review-no-verdict", false, "review gave no verdict"),
            ("other", false, "something nobody classified"),
        ];
        for (i, (_, timed_out, summary)) in cases.iter().enumerate() {
            seed_attempt(
                &pool,
                run,
                "alpha",
                &format!("C-{i}"),
                1,
                "initial",
                "failed",
                *timed_out,
                Some(summary),
            )
            .await;
        }
        let report = failure_causes(&pool, Range::All, None).await.unwrap();
        for (cause, _, _) in cases {
            let n = report
                .causes
                .iter()
                .find(|c| c.cause == cause)
                .unwrap()
                .count;
            assert_eq!(n, 1, "{cause}");
        }
        assert_eq!(report.causes.len(), FAILURE_CAUSES.len());
        assert_eq!(report.other_attempts.len(), 1);
        assert_eq!(report.other_attempts[0].job_key, "C-7");
    }

    /// Stage statistics and the Postgres series, including a
    /// never-healthy start with its cause, from seeded steps.
    #[tokio::test]
    async fn stage_and_postgres_statistics_come_from_seeded_steps() {
        let pool = mem_pool().await;
        let run = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        let t0 = Utc::now() - Duration::minutes(30);
        let mut rec = crate::attempt_steps::StepRecorder::new(&pool, run, "alpha", "S-1", 1);
        let sec = |s: i64| t0 + Duration::seconds(s);
        use crate::attempt_steps::StepKind;
        rec.record(
            "initial",
            StepKind::PostgresStart,
            "postgres_start",
            sec(0),
            sec(2),
            true,
            None,
        )
        .await;
        rec.record(
            "initial",
            StepKind::PostgresHealthy,
            "postgres_healthy",
            sec(2),
            sec(12),
            true,
            None,
        )
        .await;
        rec.record(
            "initial",
            StepKind::Coding,
            "coding",
            sec(12),
            sec(100),
            true,
            None,
        )
        .await;
        let mut rec2 = crate::attempt_steps::StepRecorder::new(&pool, run, "alpha", "S-2", 1);
        rec2.record(
            "initial",
            StepKind::PostgresStart,
            "postgres_start",
            sec(200),
            sec(201),
            true,
            None,
        )
        .await;
        rec2.record(
            "initial",
            StepKind::PostgresHealthy,
            "postgres_healthy",
            sec(201),
            sec(231),
            false,
            Some("connection refused"),
        )
        .await;
        let mut rec3 = crate::attempt_steps::StepRecorder::new(&pool, run, "alpha", "S-3", 2);
        rec3.record(
            "retry-2",
            StepKind::Coding,
            "coding",
            sec(300),
            sec(360),
            true,
            None,
        )
        .await;

        let st = stages(&pool, Range::All, None).await.unwrap();
        let initial = st.stages.iter().find(|s| s.stage == "initial").unwrap();
        assert_eq!(
            initial.stats.count, 2,
            "S-1 and S-2 each form one initial attempt"
        );
        let retry = st.stages.iter().find(|s| s.stage == "retry-2").unwrap();
        assert_eq!(retry.stats.count, 1);
        assert_eq!(retry.stats.median_seconds, Some(60.0));
        let empty = st.stages.iter().find(|s| s.stage == "final").unwrap();
        assert_eq!(empty.stats.count, 0);
        assert_eq!(
            empty.stats.median_seconds, None,
            "no data is absent, not zero"
        );

        let pg = postgres(&pool, Range::All, None).await.unwrap();
        assert_eq!((pg.starts, pg.healthy, pg.never_healthy), (2, 1, 1));
        assert_eq!(pg.time_to_healthy.as_ref().unwrap().max_seconds, Some(12.0));
        assert_eq!(pg.last_failure_cause.as_deref(), Some("connection refused"));
    }

    /// An attempt recorded before step data existed is counted in
    /// the visible "no step data" figure on both series.
    #[tokio::test]
    async fn pre_instrumentation_attempts_show_in_the_no_step_data_figure() {
        let pool = mem_pool().await;
        let run = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        seed_attempt(
            &pool,
            run,
            "alpha",
            "N-1",
            1,
            "initial",
            "code_review",
            false,
            None,
        )
        .await;
        assert_eq!(
            stages(&pool, Range::All, None)
                .await
                .unwrap()
                .attempts_with_no_step_data,
            1
        );
        assert_eq!(
            postgres(&pool, Range::All, None)
                .await
                .unwrap()
                .attempts_with_no_step_data,
            1
        );
    }

    #[test]
    fn percentiles_use_nearest_rank() {
        let s = stats((1..=20).map(f64::from).collect());
        assert_eq!(s.median_seconds, Some(10.0));
        assert_eq!(s.p95_seconds, Some(19.0));
        assert_eq!(s.max_seconds, Some(20.0));
        assert_eq!(stats(vec![]).median_seconds, None);
    }

    #[test]
    fn highlights_flag_over_median_and_over_eighty_percent_of_the_timeout() {
        assert_eq!(highlight(100, Some(200), Some(1000)), (false, false));
        assert_eq!(highlight(300, Some(200), Some(1000)), (true, false));
        assert_eq!(highlight(801, Some(2000), Some(1000)), (false, true));
        assert_eq!(highlight(900, Some(200), Some(1000)), (true, true));
        // No history and no timeout flag nothing.
        assert_eq!(highlight(9999, None, None), (false, false));
    }

    #[tokio::test]
    async fn inflight_jobs_carry_stage_step_elapsed_and_the_recent_median() {
        let pool = mem_pool().await;
        let run = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        for (i, ms) in [100_000_i64, 200_000, 300_000].iter().enumerate() {
            state::job_outcome_insert(
                &pool,
                &JobOutcome {
                    run_id: run,
                    action_name: "alpha",
                    job_key: &format!("H-{i}"),
                    attempt: 1,
                    ok: true,
                    claude_ran: true,
                    claude_ok: true,
                    claude_cost_usd: 0.0,
                    attempt_counted: true,
                    summary: None,
                    stream_log_path: None,
                    duration_ms: *ms,
                    timed_out: false,
                    stage: "initial",
                    outcome: "success",
                },
            )
            .await
            .unwrap();
        }
        state::run_inflight_add(&pool, run, "LIVE-1", "LIVE-1")
            .await
            .unwrap();
        let now = Utc::now() + Duration::seconds(250);
        let jobs = inflight_jobs(&pool, now, &|_| Some(300)).await.unwrap();
        assert_eq!(jobs.len(), 1);
        let j = &jobs[0];
        assert_eq!((j.stage.as_str(), j.median_secs), ("initial", Some(200)));
        assert!(j.over_median, "{j:?}");
        assert!(j.at_risk, "250s is over 80% of a 300s timeout: {j:?}");
        assert_eq!(j.current_step, None, "no step written yet");
    }

    #[tokio::test]
    async fn inflight_elapsed_counts_from_each_jobs_own_start() {
        // SPEC-4.3.57: a job that joined the run late shows less elapsed time
        // than a sibling that started with it; a row with no `started_at` (an
        // older row) falls back to the run's start.
        let pool = mem_pool().await;
        let run = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        for key in ["EARLY-1", "LATE-1", "OLD-1"] {
            state::run_inflight_add(&pool, run, key, key).await.unwrap();
        }
        let run_started: String = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(&pool, "SELECT started_at FROM runs WHERE id = ?").into_owned(),
        ))
        .bind(run)
        .fetch_one(&pool)
        .await
        .unwrap();
        let run_start = DateTime::parse_from_rfc3339(&run_started)
            .unwrap()
            .with_timezone(&Utc);
        for (key, at) in [
            ("EARLY-1", Some(run_start)),
            ("LATE-1", Some(run_start + Duration::seconds(120))),
            ("OLD-1", None),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(
                    &pool,
                    "UPDATE run_inflight_jobs SET started_at = ? WHERE job_key = ?",
                )
                .into_owned(),
            ))
            .bind(at.map(|t| t.to_rfc3339()))
            .bind(key)
            .execute(&pool)
            .await
            .unwrap();
        }
        let now = run_start + Duration::seconds(300);
        let jobs = inflight_jobs(&pool, now, &|_| None).await.unwrap();
        let elapsed = |k: &str| {
            jobs.iter()
                .find(|j| j.job_key == k)
                .map(|j| j.elapsed_secs)
                .unwrap()
        };
        assert_eq!(elapsed("EARLY-1"), 300);
        assert_eq!(elapsed("LATE-1"), 180);
        assert_eq!(elapsed("OLD-1"), 300, "falls back to the run's start");
    }

    #[tokio::test]
    async fn mean_attempt_duration_groups_by_action() {
        let pool = mem_pool().await;
        let run = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        for (action, ms) in [("alpha", 10_000_i64), ("alpha", 30_000), ("beta", 5_000)] {
            seed_attempt(
                &pool,
                run,
                action,
                &format!("M-{ms}"),
                1,
                "initial",
                "success",
                false,
                None,
            )
            .await;
            sqlx::query(sqlx::AssertSqlSafe(
                crate::db::q(
                    &pool,
                    "UPDATE job_outcomes SET duration_ms = ? WHERE job_key = ?",
                )
                .into_owned(),
            ))
            .bind(ms)
            .bind(format!("M-{ms}"))
            .execute(&pool)
            .await
            .unwrap();
        }
        let means = mean_attempt_duration_by_action(&pool, Range::Last7Days)
            .await
            .unwrap();
        assert_eq!(
            means,
            vec![
                ActionMean {
                    action: "alpha".into(),
                    attempts: 2,
                    mean_seconds: 20.0
                },
                ActionMean {
                    action: "beta".into(),
                    attempts: 1,
                    mean_seconds: 5.0
                },
            ]
        );
    }

    /// "succeeded on the first try" is a query on `job_outcomes`.
    #[tokio::test]
    async fn attempts_by_outcome_counts_first_try_successes() {
        let pool = mem_pool().await;
        let run_id = state::run_begin(&pool, "alpha", "schedule").await.unwrap();
        let seed = |key: &'static str, attempt: u32, stage: &'static str, outcome: &'static str| {
            let pool = pool.clone();
            async move {
                state::job_outcome_insert(
                    &pool,
                    &JobOutcome {
                        run_id,
                        action_name: "alpha",
                        job_key: key,
                        attempt,
                        ok: outcome == "code_review",
                        claude_ran: true,
                        claude_ok: true,
                        claude_cost_usd: 0.0,
                        attempt_counted: true,
                        summary: None,
                        stream_log_path: None,
                        duration_ms: 1000,
                        timed_out: false,
                        stage,
                        outcome,
                    },
                )
                .await
                .unwrap();
            }
        };
        seed("A-1", 1, "initial", "code_review").await;
        seed("A-2", 1, "initial", "queued").await;
        seed("A-2", 2, "retry-2", "code_review").await;
        seed("A-3", 1, "initial", "code_review").await;
        let rows = attempts_by_outcome(&pool, Range::All, None).await.unwrap();
        let first_try = rows
            .iter()
            .find(|r| r.stage == "initial" && r.outcome == "code_review")
            .map(|r| r.count);
        assert_eq!(first_try, Some(2));
        let second_try = rows
            .iter()
            .find(|r| r.stage == "retry-2" && r.outcome == "code_review")
            .map(|r| r.count);
        assert_eq!(second_try, Some(1));
    }

    /// The core AC. A timestamp at 02:30 UTC on a Sunday lands on
    /// Saturday 21:30 at UTC-5 and Sunday 11:30 at UTC+9, so the weekday/hour it
    /// buckets into depends on the timezone the conversion uses, proving the
    /// UTC->local conversion happens before extraction.
    #[test]
    fn weekday_hour_converts_to_local_before_extracting() {
        // 2026-06-14 is a Sunday. 02:30 UTC.
        let ts = "2026-06-14T02:30:00Z";

        // UTC: Sunday (0), hour 2.
        let utc = FixedOffset::east_opt(0).unwrap();
        assert_eq!(weekday_hour_in(ts, &utc), Some((0, 2)));

        // UTC-5: rolls back to Saturday (6), hour 21.
        let west5 = FixedOffset::west_opt(5 * 3600).unwrap();
        assert_eq!(weekday_hour_in(ts, &west5), Some((6, 21)));

        // UTC+9: stays Sunday (0) but hour 11.
        let east9 = FixedOffset::east_opt(9 * 3600).unwrap();
        assert_eq!(weekday_hour_in(ts, &east9), Some((0, 11)));

        // Unparseable input yields None, never a panic.
        assert_eq!(weekday_hour_in("not-a-timestamp", &utc), None);
    }

    #[test]
    fn range_parses_and_round_trips() {
        assert_eq!(Range::from_param("30d"), Range::Last30Days);
        assert_eq!(Range::from_param("90d"), Range::Last90Days);
        assert_eq!(Range::from_param("all"), Range::All);
        // Unknown / absent defaults to all-time.
        assert_eq!(Range::from_param(""), Range::All);
        assert_eq!(Range::from_param("bogus"), Range::All);
        assert_eq!(Range::All.as_param(), "all");
        assert_eq!(Range::Last30Days.as_param(), "30d");
    }

    /// Empty data renders every series without panicking, and the fixed-size
    /// buckets are still fully populated (7 weekdays, 24 hours, all zero).
    #[tokio::test]
    async fn empty_window_yields_zeroed_fixed_buckets() {
        let pool = mem_pool().await;
        let s = summary(&pool, Range::All, None).await.unwrap();
        assert_eq!(s.total_cost_usd, 0.0);
        assert_eq!(s.total_runs, 0);
        assert_eq!(s.total_run_minutes, 0.0);
        assert!(daily(&pool, Range::All, None).await.unwrap().is_empty());
        assert!(weekly(&pool, Range::All, None).await.unwrap().is_empty());
        assert_eq!(by_weekday(&pool, Range::All, None).await.unwrap().len(), 7);
        assert_eq!(by_hour(&pool, Range::All, None).await.unwrap().len(), 24);
    }

    /// End-to-end over seeded rows: spend + counts roll up daily/weekly, run
    /// minutes ignore a NULL `ended_at`, and the action filter narrows totals.
    #[tokio::test]
    async fn aggregates_over_seeded_rows() {
        let pool = mem_pool().await;

        // Two actions, two days of ledger spend / runs.
        state::daily_cost_add(&pool, "alpha", 1.5).await.unwrap();
        state::daily_count_increment(&pool, "alpha").await.unwrap();
        state::daily_cost_add(&pool, "beta", 0.5).await.unwrap();
        state::daily_count_increment(&pool, "beta").await.unwrap();

        // A finished run (10 min) and an in-flight run (NULL ended_at) for alpha.
        sqlx::query(sqlx::AssertSqlSafe(crate::db::q(&pool, "INSERT INTO runs (action_name, started_at, ended_at, exit_code, jobs_processed, triggered_by) VALUES (?, ?, ?, 0, 1, 'cli')").into_owned()))
            .bind("alpha")
            .bind("2026-06-14T10:00:00Z")
            .bind("2026-06-14T10:10:00Z")
            .execute(&pool)
            .await
            .unwrap();
        let inflight = state::run_begin(&pool, "alpha", "cli").await.unwrap();
        let _ = inflight;

        // Global summary sees both actions' spend / runs and the 10 finished min.
        let g = summary(&pool, Range::All, None).await.unwrap();
        assert!((g.total_cost_usd - 2.0).abs() < 1e-9);
        assert_eq!(g.total_runs, 2);
        assert!((g.total_run_minutes - 10.0).abs() < 1e-9, "{g:?}");

        // Action filter narrows spend / runs to alpha only.
        let a = summary(&pool, Range::All, Some("alpha")).await.unwrap();
        assert!((a.total_cost_usd - 1.5).abs() < 1e-9);
        assert_eq!(a.total_runs, 1);

        // Daily rolls into one calendar day; weekly into one ISO week.
        let d = daily(&pool, Range::All, None).await.unwrap();
        assert_eq!(d.len(), 1);
        assert!((d[0].cost_usd - 2.0).abs() < 1e-9);
        let w = weekly(&pool, Range::All, None).await.unwrap();
        assert_eq!(w.len(), 1);
        assert!((w[0].cost_usd - 2.0).abs() < 1e-9);

        // A job outcome contributes spend to its hour/weekday bucket.
        state::job_outcome_insert(
            &pool,
            &JobOutcome {
                run_id: 1,
                action_name: "alpha",
                job_key: "K-1",
                attempt: 1,
                ok: true,
                claude_ran: true,
                claude_ok: true,
                claude_cost_usd: 0.25,
                attempt_counted: true,
                summary: None,
                stream_log_path: None,
                duration_ms: 1000,
                timed_out: false,
                stage: "initial",
                outcome: "success",
            },
        )
        .await
        .unwrap();
        let hours = by_hour(&pool, Range::All, None).await.unwrap();
        assert_eq!(hours.len(), 24);
        let hour_cost: f64 = hours.iter().map(|h| h.cost_usd).sum();
        assert!((hour_cost - 0.25).abs() < 1e-9);
        let job_count: i64 = hours.iter().map(|h| h.job_count).sum();
        assert_eq!(job_count, 1);
        // Run starts: two runs began, bucketed somewhere across the 24 hours.
        let run_starts: i64 = hours.iter().map(|h| h.run_starts).sum();
        assert_eq!(run_starts, 2);

        let weekdays = by_weekday(&pool, Range::All, None).await.unwrap();
        assert_eq!(weekdays.len(), 7);
        let wd_cost: f64 = weekdays.iter().map(|d| d.cost_usd).sum();
        assert!((wd_cost - 0.25).abs() < 1e-9);
        // The finished run's 10 minutes land in exactly one weekday bucket.
        let wd_minutes: f64 = weekdays.iter().map(|d| d.run_minutes).sum();
        assert!((wd_minutes - 10.0).abs() < 1e-9);
    }

    async fn seed_run(pool: &DbPool, action: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                "INSERT INTO runs (action_name, started_at) VALUES (?, ?) RETURNING id",
            )
            .into_owned(),
        ))
        .bind(action)
        .bind("2026-06-14T00:00:00Z")
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_invocation(
        pool: &DbPool,
        ts: &str,
        action: &str,
        job_key: Option<&str>,
        run_id: i64,
        ok: bool,
        timed_out: bool,
        five_hour: Option<f64>,
        seven_day: Option<f64>,
        api_retries_json: Option<&str>,
    ) {
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                "INSERT INTO claude_invocations \
             (ts, action, job_key, run_id, exit_code, timed_out, ok, cost_usd, total_tokens, \
              rate_limit_status, rate_limit_type, five_hour_utilization, five_hour_resets_at, \
              seven_day_utilization, seven_day_resets_at, max_five_hour_utilization, \
              max_seven_day_utilization, overage_status, is_using_overage, api_retries_json, \
              stream_log_path) \
             VALUES (\
               ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, \
               ?, ?, \
               ?, ?, \
               ?, ?, \
               ?, ?, ?, ?)",
            )
            .into_owned(),
        ))
        .persistent(false)
        .bind(ts)
        .bind(action)
        .bind(job_key)
        .bind(run_id)
        .bind(if timed_out { 124i64 } else { 0i64 })
        .bind(timed_out as i64)
        .bind(ok as i64)
        .bind(0.01f64)
        .bind(100i64)
        .bind(five_hour.map(|_| "allowed".to_string()))
        .bind(None::<String>)
        .bind(five_hour)
        .bind(None::<String>)
        .bind(seven_day)
        .bind(None::<String>)
        .bind(five_hour)
        .bind(seven_day)
        .bind(None::<String>)
        .bind(0i64)
        .bind(api_retries_json)
        .bind("/logs/act/streams/K-attempt-1.jsonl")
        .execute(pool)
        .await
        .unwrap();
    }

    /// A populated window includes a timed-out invocation and a row
    /// with no rate-limit data at all; the gap count reflects only the latter.
    #[tokio::test]
    async fn claude_usage_reports_the_series_gaps_and_recent_table() {
        let pool = mem_pool().await;
        let run_id = seed_run(&pool, "alpha").await;

        insert_invocation(
            &pool,
            "2026-06-14T01:00:00Z",
            "alpha",
            Some("K-1"),
            run_id,
            true,
            false,
            Some(0.10),
            Some(0.05),
            None,
        )
        .await;
        // Timed out: no rate-limit event was ever reached.
        insert_invocation(
            &pool,
            "2026-06-14T02:00:00Z",
            "alpha",
            Some("K-2"),
            run_id,
            false,
            true,
            None,
            None,
            None,
        )
        .await;
        insert_invocation(
            &pool,
            "2026-06-14T03:00:00Z",
            "alpha",
            Some("K-3"),
            run_id,
            true,
            false,
            Some(0.20),
            Some(0.08),
            Some(r#"{"rate_limited":2}"#),
        )
        .await;

        let report = claude_usage(&pool, Range::All, None).await.unwrap();
        assert_eq!(report.points.len(), 3);
        assert_eq!(
            report.missing_data_count, 1,
            "only the timed-out row has no rate-limit data"
        );
        assert!(report.points[1].timed_out);
        // Oldest first for the chart.
        assert_eq!(report.points[0].ts, "2026-06-14T01:00:00Z");
        assert_eq!(report.points[2].ts, "2026-06-14T03:00:00Z");

        // Recent table: newest first, and the retries JSON is summed.
        assert_eq!(report.recent.len(), 3);
        assert_eq!(report.recent[0].ts, "2026-06-14T03:00:00Z");
        assert_eq!(report.recent[0].api_retries, 2);
        assert_eq!(report.recent[1].api_retries, 0);

        // The action filter narrows both series.
        let other_run = seed_run(&pool, "beta").await;
        insert_invocation(
            &pool,
            "2026-06-14T04:00:00Z",
            "beta",
            Some("K-4"),
            other_run,
            true,
            false,
            Some(0.5),
            Some(0.5),
            None,
        )
        .await;
        let alpha_only = claude_usage(&pool, Range::All, Some("alpha"))
            .await
            .unwrap();
        assert_eq!(alpha_only.points.len(), 3);
    }

    /// Empty data renders both series without panicking.
    #[tokio::test]
    async fn claude_usage_empty_window_yields_empty_series() {
        let pool = mem_pool().await;
        let report = claude_usage(&pool, Range::All, None).await.unwrap();
        assert!(report.points.is_empty());
        assert_eq!(report.missing_data_count, 0);
        assert!(report.recent.is_empty());
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_attempt_step(
        pool: &DbPool,
        run_id: i64,
        action: &str,
        job_key: &str,
        attempt: i64,
        seq: i64,
        kind: &str,
        label: &str,
        started: &str,
        ended: &str,
    ) {
        sqlx::query(sqlx::AssertSqlSafe(crate::db::q(pool, "INSERT INTO attempt_steps (run_id, action_name, job_key, attempt, seq, stage, kind, label, started_at, ended_at, ok) VALUES (?, ?, ?, ?, ?, 'initial', ?, ?, ?, ?, 1)").into_owned()))
            .bind(run_id)
            .bind(action)
            .bind(job_key)
            .bind(attempt)
            .bind(seq)
            .bind(kind)
            .bind(label)
            .bind(started)
            .bind(ended)
            .execute(pool)
            .await
            .unwrap();
    }

    /// SPEC-4.3.48 through SPEC-4.3.56: time-by-kind sums seconds per `kind`, the `checks` series
    /// breaks `kind = check` down by `label`, and an attempt with no
    /// `attempt_steps` rows at all (an older attempt, predating this feature)
    /// is counted separately rather than folded into either series as zero.
    #[tokio::test]
    async fn step_timing_splits_kinds_and_counts_attempts_with_no_step_data() {
        let pool = mem_pool().await;
        let run_id = seed_run(&pool, "alpha").await;

        // TEST-1: clone (10s) + check/pre-push (20s) + check/ad-hoc (5s).
        insert_attempt_step(
            &pool,
            run_id,
            "alpha",
            "TEST-1",
            1,
            1,
            "clone",
            "clone",
            "2026-06-14T00:00:00Z",
            "2026-06-14T00:00:10Z",
        )
        .await;
        insert_attempt_step(
            &pool,
            run_id,
            "alpha",
            "TEST-1",
            1,
            2,
            "check",
            "pre-push",
            "2026-06-14T00:00:10Z",
            "2026-06-14T00:00:30Z",
        )
        .await;
        insert_attempt_step(
            &pool,
            run_id,
            "alpha",
            "TEST-1",
            1,
            3,
            "check",
            "ad-hoc",
            "2026-06-14T00:00:30Z",
            "2026-06-14T00:00:35Z",
        )
        .await;
        state::job_outcome_insert(
            &pool,
            &JobOutcome {
                run_id,
                action_name: "alpha",
                job_key: "TEST-1",
                attempt: 1,
                ok: true,
                claude_ran: true,
                claude_ok: true,
                claude_cost_usd: 0.1,
                attempt_counted: true,
                summary: None,
                stream_log_path: None,
                duration_ms: 35_000,
                timed_out: false,
                stage: "initial",
                outcome: "success",
            },
        )
        .await
        .unwrap();

        // TEST-2: an older, counted attempt with no attempt_steps rows.
        state::job_outcome_insert(
            &pool,
            &JobOutcome {
                run_id,
                action_name: "alpha",
                job_key: "TEST-2",
                attempt: 1,
                ok: true,
                claude_ran: true,
                claude_ok: true,
                claude_cost_usd: 0.1,
                attempt_counted: true,
                summary: None,
                stream_log_path: None,
                duration_ms: 1000,
                timed_out: false,
                stage: "initial",
                outcome: "success",
            },
        )
        .await
        .unwrap();

        let report = step_timing(&pool, Range::All, Some("alpha")).await.unwrap();
        let clone_seconds = report
            .time_by_kind
            .iter()
            .find(|k| k.kind == "clone")
            .map(|k| k.seconds)
            .unwrap_or(0.0);
        assert!((clone_seconds - 10.0).abs() < 1e-6, "{report:?}");
        let check_seconds: f64 = report
            .time_by_kind
            .iter()
            .filter(|k| k.kind == "check")
            .map(|k| k.seconds)
            .sum();
        assert!((check_seconds - 25.0).abs() < 1e-6, "{report:?}");

        assert_eq!(report.checks.len(), 2);
        let pre_push = report
            .checks
            .iter()
            .find(|c| c.label == "pre-push")
            .unwrap();
        assert!((pre_push.seconds - 20.0).abs() < 1e-6);
        assert_eq!(pre_push.count, 1);

        assert_eq!(report.attempts_with_no_step_data, 1, "{report:?}");
    }
}
