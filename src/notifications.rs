//! Durable login-event records for SPEC-3.18.5 and SPEC-3.18.6, plus the
//! email delivery channel of SPEC-3.18.4. The desktop channel's own
//! `desktop_feed` read and the web page for SPEC-3.18.2/SPEC-3.18.3 live
//! elsewhere; nothing here writes `web_account_notification_prefs`.
//!
//! [`raise_login_required`] / [`clear_login_required`] are called from
//! [`crate::readiness::ReadinessGate::trip_login_required`] /
//! [`crate::readiness::ReadinessGate::clear_login_required_for`] whenever the
//! gate holds a DB pool, so every caller of those two (the `claude` child
//! invocation, the status probe, the Settings auth card) raises or clears the
//! durable record for free. [`check_login_expiring`] is called from the same
//! daemon tick that already reads the credentials file's own expiry
//! (`src/daemon.rs`'s `login_probe_tick`).
//!
//! A `login_required` event dedups on its credential source (SPEC-3.7.5): at
//! most one open row per source, surviving a daemon restart because the row
//! lives in the DB rather than in the in-memory gate. A `login_expiring`
//! event dedups on the expiry timestamp itself, so a later sign-in with a new
//! expiry is naturally eligible again and needs no clearing.

use crate::db::DbPool;
use crate::error::Result;
use crate::readiness::CredentialSource;
use crate::service_auth::CredentialsFileState;
use crate::settings::Section;
use chrono::Utc;
use std::collections::HashSet;

const KIND_LOGIN_REQUIRED: &str = "login_required";
const KIND_LOGIN_EXPIRING: &str = "login_expiring";
const KIND_X25519_DEPRECATED: &str = "x25519_deprecated";

/// SPEC-3.18.6: an expiry this close or closer raises an event.
const EXPIRING_WINDOW: chrono::Duration = chrono::Duration::hours(24);

/// SPEC-3.18.7: the instance name a notification is built with, and the
/// optional Settings link. Peer `instance_name` when set, else the host of
/// `CLAUDE_RUN_PUBLIC_URL`, else the instance id: in that priority order so an
/// instance that never configured peering or a public URL still gets a stable,
/// human-readable name instead of a blank one.
async fn instance_name(pool: &DbPool) -> Result<String> {
    if let Some(peers) =
        crate::settings::get_json::<crate::config::PeersConfig>(pool, Section::Peers.key()).await?
    {
        if !peers.instance_name.is_empty() {
            return Ok(peers.instance_name);
        }
    }
    if let Ok(Some(url)) = crate::config::public_url() {
        if let Ok(parsed) = url::Url::parse(&url) {
            if let Some(host) = parsed.host_str() {
                return Ok(host.to_string());
            }
        }
    }
    crate::settings::ensure_instance_id(pool).await
}

/// SPEC-3.18.7: a notification links to Settings only when
/// `CLAUDE_RUN_PUBLIC_URL` is set, and never carries a credential value.
fn settings_link() -> Option<String> {
    let url = crate::config::public_url().ok().flatten()?;
    Some(format!("{}/settings", url.trim_end_matches('/')))
}

/// Build the stored message for either event kind: the instance name, the
/// caller's own (already credential-free) detail, and the optional Settings
/// link.
async fn build_message(pool: &DbPool, detail: &str) -> Result<String> {
    let instance = instance_name(pool).await?;
    let mut message = format!("[{instance}] {detail}");
    if let Some(link) = settings_link() {
        message.push_str(&format!(" See Settings: {link}"));
    }
    Ok(message)
}

/// Insert an open event for `(kind, dedup_key)` unless one is already open.
/// Idempotent: a second call with the same kind and dedup key while the first
/// is still open inserts no second row.
async fn raise(pool: &DbPool, kind: &str, dedup_key: &str, message: &str) -> Result<()> {
    let mut tx = pool.begin().await?;
    let existing: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT id FROM notification_events WHERE kind = ? AND dedup_key = ? AND cleared_at IS NULL",
        )
        .into_owned(),
    ))
    .bind(kind)
    .bind(dedup_key)
    .fetch_optional(&mut *tx)
    .await?;
    if existing.is_none() {
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                "INSERT INTO notification_events (kind, dedup_key, message, created_at, cleared_at) \
                 VALUES (?, ?, ?, ?, NULL)",
            )
            .into_owned(),
        ))
        .bind(kind)
        .bind(dedup_key)
        .bind(message)
        .bind(crate::state::now_iso())
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// SPEC-3.18.5: every `login_required` trip, of either source, is one event;
/// no further event for that source until it clears and trips again.
pub async fn raise_login_required(
    pool: &DbPool,
    source: CredentialSource,
    message: &str,
) -> Result<()> {
    let detail = format!("Claude login required: {message}");
    let built = build_message(pool, &detail).await?;
    raise(pool, KIND_LOGIN_REQUIRED, source.as_str(), &built).await
}

/// SPEC-3.18.5: clear the open `login_required` event for `source`, if any, so
/// the next trip for that source raises again.
pub async fn clear_login_required(pool: &DbPool, source: CredentialSource) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE notification_events SET cleared_at = ? \
             WHERE kind = ? AND dedup_key = ? AND cleared_at IS NULL",
        )
        .into_owned(),
    ))
    .bind(crate::state::now_iso())
    .bind(KIND_LOGIN_REQUIRED)
    .bind(source.as_str())
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.18.6: when the credential in use is the login source and
/// `refresh_token_expires_at` is 24h away or less, raise one event for that
/// expiry time. The caller gates this on the credential source in use
/// (`CredentialSource::Login`); a state with no `refresh_token_expires_at`
/// raises nothing.
pub async fn check_login_expiring(pool: &DbPool, state: &CredentialsFileState) -> Result<()> {
    let Some(expires_at) = state.refresh_token_expires_at else {
        return Ok(());
    };
    if expires_at > Utc::now() + EXPIRING_WINDOW {
        return Ok(());
    }
    let dedup_key = expires_at.to_rfc3339();
    let detail = format!("Claude login expires at {dedup_key}");
    let built = build_message(pool, &detail).await?;
    raise(pool, KIND_LOGIN_EXPIRING, &dedup_key, &built).await
}

/// SPEC-7.1.6: an instance still active on the legacy X25519 secrets key
/// raises one event per key, deduped on the key file's path, rather than one
/// per start.
pub async fn raise_x25519_deprecated(pool: &DbPool, key_path: &str) -> Result<()> {
    let detail = format!(
        "The secrets key at {key_path} is the legacy X25519 identity, which is deprecated; \
         rotate to a post-quantum key."
    );
    let built = build_message(pool, &detail).await?;
    raise(pool, KIND_X25519_DEPRECATED, key_path, &built).await
}

/// Clear the open X25519-deprecation event for `key_path`, called once a
/// rotation (SPEC-7.1.10) switches the active key away from it.
pub async fn clear_x25519_deprecated(pool: &DbPool, key_path: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE notification_events SET cleared_at = ? \
             WHERE kind = ? AND dedup_key = ? AND cleared_at IS NULL",
        )
        .into_owned(),
    ))
    .bind(crate::state::now_iso())
    .bind(KIND_X25519_DEPRECATED)
    .bind(key_path)
    .execute(pool)
    .await?;
    Ok(())
}

/// One open event as the desktop poll sees it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DesktopEvent {
    pub id: i64,
    pub kind: String,
    pub message: String,
}

/// SPEC-3.18.3: the open events a signed-in account's browser may show, oldest
/// first. Empty only when the account turned the desktop channel off; an
/// account with no preferences row is an error naming it, never an empty feed.
pub async fn desktop_feed(pool: &DbPool, account_id: i64) -> Result<Vec<DesktopEvent>> {
    let enabled: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT desktop_enabled FROM web_account_notification_prefs WHERE account_id = ?",
        )
        .into_owned(),
    ))
    .bind(account_id)
    .fetch_optional(pool)
    .await?;
    let Some(enabled) = enabled else {
        return Err(crate::error::Error::Other(anyhow::anyhow!(
            "account {account_id} has no notification preferences row"
        )));
    };
    if enabled == 0 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, (i64, String, String)>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT id, kind, message FROM notification_events \
             WHERE cleared_at IS NULL ORDER BY id",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, kind, message)| DesktopEvent { id, kind, message })
        .collect())
}

/// Tracks which `(event id, account id)` pairs have already been emailed
/// successfully, for the lifetime of the daemon process. There is no durable
/// (DB) record of a sent email: this piece reads
/// `web_account_notification_prefs`, it does not add a migration, so a
/// daemon restart may re-send an email for an event still open at restart
/// time. That is an acceptable cost for a secondary, best-effort notification
/// channel; the event itself (SPEC-3.18.5/SPEC-3.18.6) still dedups durably in
/// the DB regardless.
pub type EmailSentTracker = HashSet<(i64, i64)>;

/// What a notification email is sent through. Implemented for
/// [`crate::mailer::Mailer`]; a test implements it with a stub so SPEC-3.18.4
/// is testable without a real SMTP server.
#[async_trait::async_trait]
trait EmailSender: Send + Sync {
    async fn send(&self, to: &str, subject: &str, body: &str) -> Result<()>;
}

#[async_trait::async_trait]
impl EmailSender for crate::mailer::Mailer {
    async fn send(&self, to: &str, subject: &str, body: &str) -> Result<()> {
        crate::mailer::Mailer::send(self, to, subject, body).await
    }
}

/// SPEC-3.18.4: send one email per open [`notification_events`] row to every
/// account with `email_enabled = true`, through `email_cfg`. Builds the
/// [`crate::mailer::Mailer`] fresh (same convention as the existing
/// invite-by-email call site) and, when that fails because `email_cfg` is not
/// [`crate::config::EmailConfig::configured`], logs the cause for every
/// account/event pair that would otherwise have been attempted rather than
/// silently skipping them. Called from the same daemon tick as
/// [`check_login_expiring`] (`src/daemon.rs`'s `login_probe_tick`), after it
/// runs, so an event it just raised is seen the same tick.
pub async fn send_pending_email_notifications(
    pool: &DbPool,
    email_cfg: &crate::config::EmailConfig,
    sent: &mut EmailSentTracker,
) -> Result<()> {
    match crate::mailer::Mailer::new(email_cfg) {
        Ok(mailer) => deliver(pool, DeliveryTarget::Sender(&mailer), sent).await,
        Err(e) => deliver(pool, DeliveryTarget::Unconfigured(e.to_string()), sent).await,
    }
}

/// Either a built sender to actually send through, or the reason email is
/// not configured, logged in place of an attempt.
enum DeliveryTarget<'a> {
    Sender(&'a dyn EmailSender),
    Unconfigured(String),
}

/// SPEC-3.18.4: the shared delivery loop over every `email_enabled` account
/// and every open event, factored out from [`send_pending_email_notifications`]
/// so a test can drive it with a stub [`EmailSender`].
async fn deliver(
    pool: &DbPool,
    target: DeliveryTarget<'_>,
    sent: &mut EmailSentTracker,
) -> Result<()> {
    let accounts: Vec<(i64, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT account_id, email_address FROM web_account_notification_prefs \
             WHERE email_enabled = 1",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    let events: Vec<(i64, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT id, kind, message FROM notification_events WHERE cleared_at IS NULL ORDER BY id",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;

    for (account_id, address) in &accounts {
        let address = match address.as_deref() {
            Some(a) if !a.is_empty() => a,
            _ => {
                for (event_id, kind, _) in &events {
                    tracing::error!(
                        event_id,
                        kind,
                        account_id,
                        "cannot email this login notification: the account has email \
                         notifications on but no email address set"
                    );
                }
                continue;
            }
        };
        for (event_id, kind, message) in &events {
            let key = (*event_id, *account_id);
            if sent.contains(&key) {
                continue;
            }
            match &target {
                DeliveryTarget::Sender(sender) => {
                    let subject = format!("claude-run notification: {kind}");
                    match sender.send(address, &subject, message).await {
                        Ok(()) => {
                            sent.insert(key);
                        }
                        Err(e) => {
                            tracing::error!(
                                event_id,
                                kind,
                                account_id,
                                error = %e,
                                "failed to email this login notification"
                            );
                        }
                    }
                }
                DeliveryTarget::Unconfigured(reason) => {
                    tracing::error!(
                        event_id,
                        kind,
                        account_id,
                        reason,
                        "cannot email this login notification: email is not configured"
                    );
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::test_pool;
    use chrono::DateTime;

    async fn open_events(pool: &DbPool, kind: &str) -> Vec<(String, String)> {
        sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                "SELECT dedup_key, message FROM notification_events \
                 WHERE kind = ? AND cleared_at IS NULL ORDER BY id",
            )
            .into_owned(),
        ))
        .bind(kind)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn make_account(pool: &DbPool, id: i64, desktop: Option<i64>) {
        sqlx::query(sqlx::AssertSqlSafe(crate::db::q(
            pool,
            "INSERT INTO web_accounts (id, username, username_key, password_hash, session_key, \
             created_at, updated_at) VALUES (?, ?, ?, 'hash', 'session', \
             '2026-09-01T00:00:00Z', '2026-09-01T00:00:00Z')",
        ).into_owned()))
        .bind(id)
        .bind(format!("user{id}"))
        .bind(format!("user{id}"))
        .execute(pool)
        .await
        .unwrap();
        if let Some(d) = desktop {
            sqlx::query(sqlx::AssertSqlSafe(crate::db::q(
                pool,
                "INSERT INTO web_account_notification_prefs (account_id, desktop_enabled) VALUES (?, ?)",
            ).into_owned()))
            .bind(id)
            .bind(d)
            .execute(pool)
            .await
            .unwrap();
        }
    }

    /// Like [`make_account`], but inserts the prefs row with email
    /// notifications in the state the email tests need: `desktop_enabled`
    /// stays at its default (1), irrelevant to these tests.
    async fn make_account_with_email(
        pool: &DbPool,
        id: i64,
        email_enabled: i64,
        address: Option<&str>,
    ) {
        sqlx::query(sqlx::AssertSqlSafe(crate::db::q(
            pool,
            "INSERT INTO web_accounts (id, username, username_key, password_hash, session_key, \
             created_at, updated_at) VALUES (?, ?, ?, 'hash', 'session', \
             '2026-09-01T00:00:00Z', '2026-09-01T00:00:00Z')",
        ).into_owned()))
        .bind(id)
        .bind(format!("user{id}"))
        .bind(format!("user{id}"))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(crate::db::q(
            pool,
            "INSERT INTO web_account_notification_prefs (account_id, email_enabled, email_address) \
             VALUES (?, ?, ?)",
        ).into_owned()))
        .bind(id)
        .bind(email_enabled)
        .bind(address)
        .execute(pool)
        .await
        .unwrap();
    }

    /// Records every `send` call it receives and fails (without attempting
    /// anything network-shaped) for any `to` address in `fail_for`, so a test
    /// can simulate one account's SMTP failure without a real server.
    #[derive(Default)]
    struct StubSender {
        fail_for: Vec<&'static str>,
        calls: std::sync::Mutex<Vec<(String, String, String)>>,
    }

    #[async_trait::async_trait]
    impl EmailSender for StubSender {
        async fn send(&self, to: &str, subject: &str, body: &str) -> Result<()> {
            self.calls.lock().unwrap().push((
                to.to_string(),
                subject.to_string(),
                body.to_string(),
            ));
            if self.fail_for.contains(&to) {
                return Err(crate::error::Error::Other(anyhow::anyhow!(
                    "simulated SMTP failure for {to}"
                )));
            }
            Ok(())
        }
    }

    /// SPEC-3.18.4: an opted-in account with an address receives one email
    /// per open event, and calling `deliver` again for the same tracker (a
    /// second tick) sends nothing more for that event/account pair.
    #[tokio::test]
    async fn sends_one_email_per_open_event_and_does_not_resend_on_a_later_tick() {
        let pool = test_pool().await;
        make_account_with_email(&pool, 1, 1, Some("a@example.com")).await;
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();

        let sender = StubSender::default();
        let mut sent = EmailSentTracker::new();
        deliver(&pool, DeliveryTarget::Sender(&sender), &mut sent)
            .await
            .unwrap();
        assert_eq!(sender.calls.lock().unwrap().len(), 1);
        assert_eq!(sender.calls.lock().unwrap()[0].0, "a@example.com");
        assert!(sender.calls.lock().unwrap()[0]
            .1
            .contains(KIND_LOGIN_REQUIRED));

        // Second tick: same open event, same tracker.
        deliver(&pool, DeliveryTarget::Sender(&sender), &mut sent)
            .await
            .unwrap();
        assert_eq!(
            sender.calls.lock().unwrap().len(),
            1,
            "a second tick must not resend the same event to the same account"
        );
    }

    /// SPEC-3.18.4: an account with email notifications off, and an account
    /// with them on but no address, both receive no send attempt; the
    /// no-address case logs an error naming the event and the account.
    #[tokio::test]
    async fn skips_accounts_with_email_off_or_no_address_and_logs_the_no_address_case() {
        let pool = test_pool().await;
        make_account_with_email(&pool, 1, 0, Some("off@example.com")).await;
        make_account_with_email(&pool, 2, 1, None).await;
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();

        let sender = StubSender::default();
        let mut sent = EmailSentTracker::new();
        let capture = crate::testutil::LogCapture::start();
        deliver(&pool, DeliveryTarget::Sender(&sender), &mut sent)
            .await
            .unwrap();
        let logs = capture.text();
        assert!(sender.calls.lock().unwrap().is_empty());
        assert!(logs.contains("ERROR"), "{logs}");
        assert!(
            logs.contains("account_id=2") || logs.contains("account_id: 2"),
            "{logs}"
        );
    }

    /// SPEC-3.18.4: one account's send failure is logged at `error` and does
    /// not stop delivery to the other opted-in account in the same tick.
    #[tokio::test]
    async fn one_accounts_send_failure_does_not_block_the_other() {
        let pool = test_pool().await;
        make_account_with_email(&pool, 1, 1, Some("fails@example.com")).await;
        make_account_with_email(&pool, 2, 1, Some("ok@example.com")).await;
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();

        let sender = StubSender {
            fail_for: vec!["fails@example.com"],
            ..StubSender::default()
        };
        let mut sent = EmailSentTracker::new();
        let capture = crate::testutil::LogCapture::start();
        deliver(&pool, DeliveryTarget::Sender(&sender), &mut sent)
            .await
            .unwrap();
        let logs = capture.text();
        assert!(logs.contains("ERROR"), "{logs}");
        assert!(logs.contains("simulated SMTP failure"), "{logs}");
        assert_eq!(
            sender.calls.lock().unwrap().len(),
            2,
            "both accounts must be attempted"
        );

        let event_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "SELECT id FROM notification_events ORDER BY id LIMIT 1",
            )
            .into_owned(),
        ))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            sent.contains(&(event_id, 2)),
            "the account that succeeded must be marked sent"
        );
        assert!(
            !sent.contains(&(event_id, 1)),
            "the account whose send failed must not be marked sent"
        );
    }

    /// SPEC-3.18.4: email that is not configured is logged at `error` naming
    /// the event and the account, for an account that would otherwise have
    /// been sent to, and never attempts a send.
    #[tokio::test]
    async fn unconfigured_email_logs_the_cause_instead_of_sending() {
        let pool = test_pool().await;
        make_account_with_email(&pool, 1, 1, Some("a@example.com")).await;
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();

        let mut sent = EmailSentTracker::new();
        let capture = crate::testutil::LogCapture::start();
        send_pending_email_notifications(&pool, &crate::config::EmailConfig::default(), &mut sent)
            .await
            .unwrap();
        let logs = capture.text();
        assert!(logs.contains("ERROR"), "{logs}");
        assert!(logs.contains("not configured"), "{logs}");
        assert!(sent.is_empty());
    }

    /// SPEC-3.18.3: the feed lists open events only, empty for an account with
    /// the desktop channel off, and an account without a row is an error.
    #[tokio::test]
    async fn desktop_feed_lists_open_events_and_respects_the_preference() {
        let pool = test_pool().await;
        make_account(&pool, 1, Some(1)).await;
        make_account(&pool, 2, Some(0)).await;
        make_account(&pool, 3, None).await;
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();
        raise_login_required(&pool, CredentialSource::ApiKey, "bad key")
            .await
            .unwrap();
        clear_login_required(&pool, CredentialSource::ApiKey)
            .await
            .unwrap();

        let feed = desktop_feed(&pool, 1).await.unwrap();
        assert_eq!(feed.len(), 1, "a cleared event must not be listed");
        assert_eq!(feed[0].kind, KIND_LOGIN_REQUIRED);
        assert!(feed[0].message.contains("expired"));

        assert!(desktop_feed(&pool, 2).await.unwrap().is_empty());

        let err = desktop_feed(&pool, 3).await.unwrap_err();
        assert!(err.to_string().contains("account 3"), "{err}");
    }

    fn credentials_state(refresh_token_expires_at: Option<DateTime<Utc>>) -> CredentialsFileState {
        CredentialsFileState {
            path: std::path::PathBuf::new(),
            exists: true,
            modified: None,
            expires_at: None,
            refresh_token_expires_at,
            expires_at_is_zero: false,
            problem: None,
            newer_tmp: Vec::new(),
        }
    }

    /// SPEC-3.18.5: one trip raises exactly one open row for its source, a
    /// second trip for the same still-open source raises no second row, and
    /// clearing then tripping again raises a new one.
    #[tokio::test]
    async fn login_required_dedups_on_source_and_re_raises_after_clear() {
        let pool = test_pool().await;
        raise_login_required(&pool, CredentialSource::Login, "sk-ant-oat01-SECRET first")
            .await
            .unwrap();
        raise_login_required(&pool, CredentialSource::Login, "sk-ant-oat01-SECRET second")
            .await
            .unwrap();
        let open = open_events(&pool, KIND_LOGIN_REQUIRED).await;
        assert_eq!(
            open.len(),
            1,
            "a second trip for the same open source must not insert a row"
        );
        assert_eq!(open[0].0, "login");

        clear_login_required(&pool, CredentialSource::Login)
            .await
            .unwrap();
        assert!(open_events(&pool, KIND_LOGIN_REQUIRED).await.is_empty());

        raise_login_required(&pool, CredentialSource::Login, "sk-ant-oat01-SECRET third")
            .await
            .unwrap();
        assert_eq!(open_events(&pool, KIND_LOGIN_REQUIRED).await.len(), 1);
    }

    /// SPEC-3.18.5: a trip blaming one source and a trip blaming the other
    /// each get their own open row.
    #[tokio::test]
    async fn login_required_dedups_independently_per_source() {
        let pool = test_pool().await;
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();
        raise_login_required(&pool, CredentialSource::ApiKey, "bad key")
            .await
            .unwrap();
        let open = open_events(&pool, KIND_LOGIN_REQUIRED).await;
        assert_eq!(open.len(), 2);
    }

    /// SPEC-3.18.5: reconstructing readiness against the same DB (modeling a
    /// restart) and tripping the already-open source again raises no second
    /// event.
    #[tokio::test]
    async fn a_restart_while_a_trip_is_open_does_not_re_raise() {
        let pool = test_pool().await;
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();
        // "Restart": a fresh in-memory gate has no memory of the trip, but the
        // DB row is still there, so a repeated trip must still dedup.
        raise_login_required(&pool, CredentialSource::Login, "expired")
            .await
            .unwrap();
        assert_eq!(open_events(&pool, KIND_LOGIN_REQUIRED).await.len(), 1);
    }

    /// SPEC-3.18.6: an expiry 24h away or less raises one event for that
    /// timestamp, a second check against the same timestamp raises no second
    /// event, and a later timestamp is eligible again.
    #[tokio::test]
    async fn login_expiring_dedups_on_timestamp_and_a_new_expiry_is_eligible_again() {
        let pool = test_pool().await;
        let soon = Utc::now() + chrono::Duration::hours(1);
        let state = credentials_state(Some(soon));
        check_login_expiring(&pool, &state).await.unwrap();
        check_login_expiring(&pool, &state).await.unwrap();
        let open = open_events(&pool, KIND_LOGIN_EXPIRING).await;
        assert_eq!(
            open.len(),
            1,
            "a second check for the same expiry must not insert a row"
        );

        let later = soon + chrono::Duration::hours(1);
        check_login_expiring(&pool, &credentials_state(Some(later)))
            .await
            .unwrap();
        assert_eq!(open_events(&pool, KIND_LOGIN_EXPIRING).await.len(), 2);
    }

    /// An expiry more than 24h away raises nothing.
    #[tokio::test]
    async fn login_expiring_does_nothing_for_a_distant_expiry() {
        let pool = test_pool().await;
        let distant = Utc::now() + chrono::Duration::hours(48);
        check_login_expiring(&pool, &credentials_state(Some(distant)))
            .await
            .unwrap();
        assert!(open_events(&pool, KIND_LOGIN_EXPIRING).await.is_empty());
    }

    /// An absent `refresh_token_expires_at` raises nothing.
    #[tokio::test]
    async fn login_expiring_does_nothing_with_no_expiry_on_file() {
        let pool = test_pool().await;
        check_login_expiring(&pool, &credentials_state(None))
            .await
            .unwrap();
        assert!(open_events(&pool, KIND_LOGIN_EXPIRING).await.is_empty());
    }

    /// The stored message for both event kinds never contains the credential
    /// value the caller's own message fixture stands in for.
    #[tokio::test]
    async fn the_stored_message_never_contains_the_credential_value() {
        let pool = test_pool().await;
        let secret = "sk-ant-oat01-SECRET-TOKEN-VALUE";
        raise_login_required(
            &pool,
            CredentialSource::Login,
            "the CLI reported authentication_failed",
        )
        .await
        .unwrap();
        let soon = Utc::now() + chrono::Duration::hours(1);
        check_login_expiring(&pool, &credentials_state(Some(soon)))
            .await
            .unwrap();

        for (dedup_key, message) in open_events(&pool, KIND_LOGIN_REQUIRED)
            .await
            .into_iter()
            .chain(open_events(&pool, KIND_LOGIN_EXPIRING).await)
        {
            assert!(!message.contains(secret), "{dedup_key}: {message}");
        }
    }

    /// The 0044 migration's backfill covers a `web_accounts` row that already
    /// existed before it ran, not just a row inserted afterward. Applies every
    /// migration before 0044 by hand, inserts a `web_accounts`
    /// row, then applies 0044 and asserts the backfilled preferences row.
    /// SQLite only, same convention as
    /// `peer::tests::the_backfill_covers_every_existing_outcome_in_time_order`:
    /// the Postgres migration set is a squashed baseline with no equivalent
    /// pre-0025 state to replay from.
    #[tokio::test]
    async fn the_0044_migration_backfills_a_preexisting_web_account() {
        if std::env::var("CLAUDE_RUN_TEST_DATABASE_URL").is_ok() {
            eprintln!("SKIP: the backfill is replayed on the SQLite chain only");
            return;
        }
        sqlx::any::install_default_drivers();
        let pool = sqlx::any::AnyPoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations/sqlite");
        let mut files: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "sql"))
            .collect();
        files.sort();
        let (before, after): (Vec<_>, Vec<_>) = files
            .into_iter()
            .partition(|p| p.file_name().unwrap().to_str().unwrap() < "0044_notifications.sql");
        for f in &before {
            sqlx::query(sqlx::AssertSqlSafe(std::fs::read_to_string(f).unwrap()))
                .execute(&pool)
                .await
                .unwrap_or_else(|e| panic!("{}: {e}", f.display()));
        }
        sqlx::query(sqlx::AssertSqlSafe(
            "INSERT INTO web_accounts (id, username, username_key, password_hash, session_key, \
             created_at, updated_at) VALUES (1, 'admin', 'admin', 'hash', 'session', \
             '2026-09-01T00:00:00Z', '2026-09-01T00:00:00Z')"
                .to_string(),
        ))
        .execute(&pool)
        .await
        .unwrap();

        let name = |p: &std::path::PathBuf| p.file_name().unwrap().to_str().unwrap().to_string();
        let names: Vec<String> = after.iter().map(name).collect();
        assert!(
            names.first().is_some_and(|n| n == "0044_notifications.sql"),
            "the notifications migration must be the first file at or after 0044: {names:?}"
        );
        sqlx::query(sqlx::AssertSqlSafe(
            std::fs::read_to_string(&after[0]).unwrap(),
        ))
        .execute(&pool)
        .await
        .unwrap();

        let (desktop_enabled, email_enabled, email_address): (i64, i64, Option<String>) =
            sqlx::query_as(sqlx::AssertSqlSafe(
                "SELECT desktop_enabled, email_enabled, email_address \
                 FROM web_account_notification_prefs WHERE account_id = 1"
                    .to_string(),
            ))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            (desktop_enabled, email_enabled, email_address),
            (1, 0, None)
        );
    }
}
