//! SPEC-3.12.11: the finalize failure of each attempt, kept so a run can tell
//! an exact repeat of the previous attempt's push or PR-create failure from a
//! new one. A repeat parks the issue instead of spending another attempt.

use crate::db::DbPool;
use crate::error::Result;
use chrono::Utc;

/// One attempt's recorded finalize failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptFailure {
    pub attempt: u32,
    /// The failed finalize step: `push` or `pr_create`.
    pub path: String,
    /// The redacted failure text posted on the issue.
    pub cause: String,
    /// The branch tip when it failed; `None` when git could not read it.
    pub tip_sha: Option<String>,
}

impl AttemptFailure {
    /// SPEC-3.12.11: a repeat needs the same path, an equal cause text, and the
    /// same known tip commit. An unreadable tip never matches.
    pub fn repeats(&self, path: &str, cause: &str, tip_sha: Option<&str>) -> bool {
        self.path == path
            && self.cause == cause
            && matches!((self.tip_sha.as_deref(), tip_sha), (Some(a), Some(b)) if a == b)
    }
}

/// Store (or replace) the failure of `attempt`.
pub async fn record(
    pool: &DbPool,
    action_name: &str,
    job_key: &str,
    failure: &AttemptFailure,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO attempt_failures (action_name, job_key, attempt, path, cause, tip_sha, recorded_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT (action_name, job_key, attempt) DO UPDATE SET \
             path = excluded.path, cause = excluded.cause, tip_sha = excluded.tip_sha, \
             recorded_at = excluded.recorded_at",
        )
        .into_owned(),
    ))
    .bind(action_name)
    .bind(job_key)
    .bind(i64::from(failure.attempt))
    .bind(&failure.path)
    .bind(&failure.cause)
    .bind(failure.tip_sha.as_deref())
    .bind(Utc::now().to_rfc3339())
    .execute(pool)
    .await?;
    Ok(())
}

/// The failure recorded for the attempt right before `attempt`, if any. An
/// older attempt's failure is not "the previous attempt", so it is not returned.
pub async fn previous(
    pool: &DbPool,
    action_name: &str,
    job_key: &str,
    attempt: u32,
) -> Result<Option<AttemptFailure>> {
    let Some(before) = attempt.checked_sub(1).filter(|n| *n > 0) else {
        return Ok(None);
    };
    let row = sqlx::query_as::<_, (i64, String, String, Option<String>)>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT attempt, path, cause, tip_sha FROM attempt_failures \
             WHERE action_name = ? AND job_key = ? AND attempt = ?",
        )
        .into_owned(),
    ))
    .bind(action_name)
    .bind(job_key)
    .bind(i64::from(before))
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(attempt, path, cause, tip_sha)| AttemptFailure {
        attempt: u32::try_from(attempt).unwrap_or(before),
        path,
        cause,
        tip_sha,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::test_pool;

    fn failure(attempt: u32, cause: &str, tip: Option<&str>) -> AttemptFailure {
        AttemptFailure {
            attempt,
            path: "pr_create".to_string(),
            cause: cause.to_string(),
            tip_sha: tip.map(str::to_string),
        }
    }

    #[tokio::test]
    async fn only_the_attempt_right_before_is_previous() {
        let pool = test_pool().await;
        record(
            &pool,
            "youtrack",
            "PROJ-1",
            &failure(2, "boom", Some("aaa")),
        )
        .await
        .unwrap();
        assert!(previous(&pool, "youtrack", "PROJ-1", 3)
            .await
            .unwrap()
            .is_some());
        assert!(previous(&pool, "youtrack", "PROJ-1", 4)
            .await
            .unwrap()
            .is_none());
        assert!(previous(&pool, "youtrack", "PROJ-2", 3)
            .await
            .unwrap()
            .is_none());
        assert!(previous(&pool, "other", "PROJ-1", 3)
            .await
            .unwrap()
            .is_none());
        assert!(previous(&pool, "youtrack", "PROJ-1", 1)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn recording_an_attempt_again_replaces_it() {
        let pool = test_pool().await;
        record(
            &pool,
            "youtrack",
            "PROJ-1",
            &failure(1, "first", Some("aaa")),
        )
        .await
        .unwrap();
        record(&pool, "youtrack", "PROJ-1", &failure(1, "second", None))
            .await
            .unwrap();
        let got = previous(&pool, "youtrack", "PROJ-1", 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.cause, "second");
        assert_eq!(got.tip_sha, None);
    }

    #[test]
    fn a_repeat_needs_the_same_path_cause_and_known_tip() {
        let prev = failure(1, "boom", Some("aaa"));
        assert!(prev.repeats("pr_create", "boom", Some("aaa")));
        assert!(!prev.repeats("push", "boom", Some("aaa")));
        assert!(!prev.repeats("pr_create", "bang", Some("aaa")));
        assert!(!prev.repeats("pr_create", "boom", Some("bbb")));
        assert!(!prev.repeats("pr_create", "boom", None));
        assert!(!failure(1, "boom", None).repeats("pr_create", "boom", None));
    }
}
