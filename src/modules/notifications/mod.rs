pub mod email;
pub mod fcm;
pub mod routes;
pub mod worker;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::{config::Config, error::AppResult};

#[derive(Debug, Clone)]
pub struct FcmPushRequest {
    pub recipient_user_id: Uuid,
    pub category: String,
    pub channel_id: String,
    pub title: String,
    pub body: String,
    pub route: String,
    pub entity_id: Option<String>,
    pub chat_id: Option<String>,
    pub run_at: Option<DateTime<Utc>>,
}

/// Enqueues an `fcm_push` job in PostgreSQL `notification_jobs` and returns its job ID if created.
/// Respects user-level notification preferences (`notif_matches`, `notif_messages`, `notif_confessions`).
pub async fn enqueue_fcm_push(
    db: &PgPool,
    notify: &Notify,
    req: FcmPushRequest,
) -> AppResult<Option<Uuid>> {
    let prefs: Option<(bool, bool, bool)> = sqlx::query_as(
        "SELECT notif_matches, notif_messages, notif_confessions FROM users WHERE id = $1",
    )
    .bind(req.recipient_user_id)
    .fetch_optional(db)
    .await?;

    let Some((notif_matches, notif_messages, notif_confessions)) = prefs else {
        return Ok(None);
    };

    let allowed = match req.channel_id.as_str() {
        "matches" => notif_matches,
        "messages" => notif_messages,
        "confessions" => notif_confessions,
        _ => true,
    };

    if !allowed {
        return Ok(None);
    }

    // Check if the user has at least one registered device unless this is a future-scheduled reminder.
    if req.run_at.is_none() {
        let has_device: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM user_devices WHERE user_id = $1)")
                .bind(req.recipient_user_id)
                .fetch_one(db)
                .await?;
        if !has_device {
            return Ok(None);
        }
    }

    let payload = json!({
        "title": req.title,
        "body": req.body,
        "channel_id": req.channel_id,
        "route": req.route,
        "entity_id": req.entity_id,
        "chat_id": req.chat_id,
    });

    let job_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO notification_jobs (
            channel, recipient_user_id, category, payload, run_at
        )
        VALUES ('fcm_push', $1, $2, $3, COALESCE($4, NOW()))
        RETURNING id
        "#,
    )
    .bind(req.recipient_user_id)
    .bind(&req.category)
    .bind(payload)
    .bind(req.run_at)
    .fetch_one(db)
    .await?;

    if req.run_at.is_none() {
        notify.notify_one();
    }

    Ok(Some(job_id))
}

/// Enqueues admin email (and webhook if configured) respecting a 15-minute `dedupe_key` cooldown.
pub async fn enqueue_admin_alert(
    db: &PgPool,
    config: &Config,
    notify: &Notify,
    category: &str,
    dedupe_key: Option<&str>,
    subject: &str,
    body: &str,
    metadata: Value,
) -> AppResult<()> {
    if let Some(key) = dedupe_key {
        let recently_sent: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS(
                SELECT 1 FROM notification_jobs
                WHERE dedupe_key = $1
                  AND created_at > NOW() - INTERVAL '15 minutes'
            )
            "#,
        )
        .bind(key)
        .fetch_one(db)
        .await?;

        if recently_sent {
            tracing::debug!(dedupe_key = %key, "Suppressed duplicate admin alert within 15m cooldown");
            return Ok(());
        }
    }

    let payload = json!({
        "subject": subject,
        "body": body,
        "metadata": metadata,
    });

    let recipients = if config.admin_alert_emails.is_empty() {
        None
    } else {
        Some(config.admin_alert_emails.join(","))
    };

    sqlx::query(
        r#"
        INSERT INTO notification_jobs (
            channel, recipient_email, category, dedupe_key, payload
        )
        VALUES ('admin_email', $1, $2, $3, $4)
        "#,
    )
    .bind(recipients)
    .bind(category)
    .bind(dedupe_key)
    .bind(&payload)
    .execute(db)
    .await?;

    if !config.admin_webhook_url.trim().is_empty() {
        sqlx::query(
            r#"
            INSERT INTO notification_jobs (
                channel, category, dedupe_key, payload
            )
            VALUES ('admin_webhook', $1, $2, $3)
            "#,
        )
        .bind(category)
        .bind(dedupe_key)
        .bind(&payload)
        .execute(db)
        .await?;
    }

    notify.notify_one();
    Ok(())
}
