use axum::{extract::State, routing::post, Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::AdminUser,
    state::AppState,
};

#[derive(Debug, Deserialize)]
pub struct BroadcastRequest {
    pub title: String,
    pub body: String,
    #[serde(default = "default_channel_id")]
    pub channel_id: String,
    #[serde(default = "default_route")]
    pub route: String,
    #[serde(default)]
    pub entity_id: Option<String>,
}

fn default_channel_id() -> String {
    "messages".to_string()
}

fn default_route() -> String {
    "/campus".to_string()
}

#[derive(Debug, Serialize)]
pub struct BroadcastResponse {
    pub enqueued_users: usize,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/admin/notifications/broadcast", post(broadcast_notification))
}

async fn broadcast_notification(
    _admin: AdminUser,
    State(state): State<AppState>,
    Json(req): Json<BroadcastRequest>,
) -> AppResult<Json<BroadcastResponse>> {
    let title = req.title.trim();
    let body = req.body.trim();
    if title.is_empty() || body.is_empty() {
        return Err(AppError::validation(
            "Both title and body are required for broadcast.",
        ));
    }

    let channel_id = match req.channel_id.as_str() {
        "matches" | "messages" | "confessions" => req.channel_id.as_str(),
        _ => {
            return Err(AppError::validation_field(
                "channel_id",
                "channel_id must be one of: matches, messages, confessions.",
            ))
        }
    };

    let user_ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT DISTINCT user_id FROM user_devices")
            .fetch_all(&state.db)
            .await?;

    let payload = json!({
        "title": title,
        "body": body,
        "channel_id": channel_id,
        "route": req.route,
        "entity_id": req.entity_id,
        "chat_id": serde_json::Value::Null,
    });

    if !user_ids.is_empty() {
        sqlx::query(
            r#"
            INSERT INTO notification_jobs (channel, recipient_user_id, category, payload)
            SELECT 'fcm_push', uid, 'admin_broadcast', $2
            FROM UNNEST($1::uuid[]) AS uid
            "#,
        )
        .bind(&user_ids)
        .bind(&payload)
        .execute(&state.db)
        .await?;

        state.notif_notify.notify_one();
    }

    Ok(Json(BroadcastResponse {
        enqueued_users: user_ids.len(),
    }))
}
