use std::{sync::Arc, time::Duration};

use chrono::Utc;
use serde_json::Value;
use sqlx::FromRow;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{
    modules::notifications::{
        email::{send_admin_webhook, EmailSendError},
        fcm::FcmSendOutcome,
    },
    state::AppState,
};

const RETRY_DELAYS_SECS: [i64; 4] = [30, 120, 600, 1800];

#[derive(Debug, FromRow)]
struct ClaimedJob {
    id: Uuid,
    channel: String,
    recipient_user_id: Option<Uuid>,
    recipient_email: Option<String>,
    payload: Value,
    attempts: i16,
    max_attempts: i16,
}

#[derive(Debug, FromRow)]
struct DeviceRow {
    id: Uuid,
    push_token: String,
}

pub fn spawn_notification_worker(state: AppState) {
    tokio::spawn(async move {
        let concurrency_sem = Arc::new(Semaphore::new(10));
        loop {
            match process_due_batch(&state, &concurrency_sem).await {
                Ok(claimed_count) if claimed_count == 20 => {
                    // Drain backlog immediately when a full batch was claimed.
                    continue;
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::error!(error = %e, "Notification worker batch error");
                }
            }

            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = state.notif_notify.notified() => {}
            }
        }
    });
}

async fn process_due_batch(
    state: &AppState,
    concurrency_sem: &Arc<Semaphore>,
) -> Result<usize, sqlx::Error> {
    let jobs: Vec<ClaimedJob> = sqlx::query_as(
        r#"
        WITH due AS (
            SELECT id
            FROM notification_jobs
            WHERE status = 'pending' AND run_at <= NOW()
            ORDER BY run_at ASC, id ASC
            LIMIT 20
            FOR UPDATE SKIP LOCKED
        )
        UPDATE notification_jobs nj
        SET status = 'processing'
        FROM due
        WHERE nj.id = due.id
        RETURNING
            nj.id,
            nj.channel,
            nj.recipient_user_id,
            nj.recipient_email,
            nj.payload,
            nj.attempts,
            nj.max_attempts
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    let count = jobs.len();
    if count == 0 {
        return Ok(0);
    }

    let mut handles = Vec::with_capacity(count);
    for job in jobs {
        let permit = concurrency_sem
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore not closed");
        let st = state.clone();
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            dispatch_single_job(&st, job).await;
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    Ok(count)
}

async fn dispatch_single_job(state: &AppState, job: ClaimedJob) {
    let outcome = match job.channel.as_str() {
        "fcm_push" => dispatch_fcm_job(state, &job).await,
        "admin_email" => dispatch_admin_email_job(state, &job).await,
        "admin_webhook" => dispatch_admin_webhook_job(state, &job).await,
        other => JobOutcome::PermanentFailure(format!("Unknown channel: {other}")),
    };

    match outcome {
        JobOutcome::Sent => {
            let _ = sqlx::query("UPDATE notification_jobs SET status = 'sent', last_error = NULL WHERE id = $1")
                .bind(job.id)
                .execute(&state.db)
                .await;
        }
        JobOutcome::RetryableFailure(err_msg) => {
            let next_attempt = job.attempts + 1;
            if next_attempt >= job.max_attempts {
                let _ = sqlx::query(
                    "UPDATE notification_jobs SET status = 'failed', attempts = $2, last_error = $3 WHERE id = $1",
                )
                .bind(job.id)
                .bind(next_attempt)
                .bind(&err_msg)
                .execute(&state.db)
                .await;
            } else {
                let delay_idx = (next_attempt.saturating_sub(1) as usize).min(RETRY_DELAYS_SECS.len() - 1);
                let delay_secs = RETRY_DELAYS_SECS[delay_idx];
                let next_run = Utc::now() + chrono::Duration::seconds(delay_secs);
                let _ = sqlx::query(
                    "UPDATE notification_jobs SET status = 'pending', attempts = $2, run_at = $3, last_error = $4 WHERE id = $1",
                )
                .bind(job.id)
                .bind(next_attempt)
                .bind(next_run)
                .bind(&err_msg)
                .execute(&state.db)
                .await;
            }
        }
        JobOutcome::PermanentFailure(err_msg) => {
            let _ = sqlx::query(
                "UPDATE notification_jobs SET status = 'failed', attempts = attempts + 1, last_error = $2 WHERE id = $1",
            )
            .bind(job.id)
            .bind(&err_msg)
            .execute(&state.db)
            .await;
        }
    }
}

enum JobOutcome {
    Sent,
    RetryableFailure(String),
    PermanentFailure(String),
}

async fn dispatch_fcm_job(state: &AppState, job: &ClaimedJob) -> JobOutcome {
    let Some(user_id) = job.recipient_user_id else {
        return JobOutcome::PermanentFailure("Missing recipient_user_id".to_string());
    };

    let devices: Vec<DeviceRow> = match sqlx::query_as(
        "SELECT id, push_token FROM user_devices WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_all(&state.db)
    .await
    {
        Ok(d) => d,
        Err(e) => return JobOutcome::RetryableFailure(format!("DB query failed: {e}")),
    };

    if devices.is_empty() {
        return JobOutcome::Sent;
    }

    let title = job
        .payload
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or("Trashly");
    let body = job
        .payload
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let channel_id = job
        .payload
        .get("channel_id")
        .and_then(|v| v.as_str())
        .unwrap_or("messages");
    let route = job
        .payload
        .get("route")
        .and_then(|v| v.as_str())
        .unwrap_or("/feed");
    let entity_id = job.payload.get("entity_id").and_then(|v| v.as_str());
    let chat_id = job.payload.get("chat_id").and_then(|v| v.as_str());

    let mut retry_err: Option<String> = None;

    for device in devices {
        match state
            .fcm_client
            .send_to_token(
                &device.push_token,
                title,
                body,
                channel_id,
                route,
                entity_id,
                chat_id,
            )
            .await
        {
            FcmSendOutcome::Sent => {}
            FcmSendOutcome::UnregisteredToken => {
                let _ = sqlx::query("DELETE FROM user_devices WHERE id = $1")
                    .bind(device.id)
                    .execute(&state.db)
                    .await;
                tracing::info!(device_id = %device.id, "Removed unregistered FCM device token");
            }
            FcmSendOutcome::RetryableError(err) => {
                retry_err = Some(err);
            }
            FcmSendOutcome::PermanentError(err) => {
                tracing::warn!(device_id = %device.id, error = %err, "Permanent FCM send error");
            }
        }
    }

    if let Some(err) = retry_err {
        JobOutcome::RetryableFailure(err)
    } else {
        JobOutcome::Sent
    }
}

async fn dispatch_admin_email_job(state: &AppState, job: &ClaimedJob) -> JobOutcome {
    let recipients: Vec<String> = job
        .recipient_email
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    let to = if recipients.is_empty() {
        state.config.admin_alert_emails.clone()
    } else {
        recipients
    };

    let subject = job
        .payload
        .get("subject")
        .and_then(|v| v.as_str())
        .unwrap_or("[Trashly] Admin Alert");
    let body = job
        .payload
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    match state.email_sender.send_email(&to, subject, body, None).await {
        Ok(()) => JobOutcome::Sent,
        Err(EmailSendError::Retryable(e)) => JobOutcome::RetryableFailure(e),
        Err(EmailSendError::Permanent(e)) => JobOutcome::PermanentFailure(e),
    }
}

async fn dispatch_admin_webhook_job(state: &AppState, job: &ClaimedJob) -> JobOutcome {
    let subject = job
        .payload
        .get("subject")
        .and_then(|v| v.as_str())
        .unwrap_or("[Trashly] Admin Alert");
    let body = job
        .payload
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    match send_admin_webhook(&state.http, &state.config.admin_webhook_url, subject, body).await {
        Ok(()) => JobOutcome::Sent,
        Err(EmailSendError::Retryable(e)) => JobOutcome::RetryableFailure(e),
        Err(EmailSendError::Permanent(e)) => JobOutcome::PermanentFailure(e),
    }
}
