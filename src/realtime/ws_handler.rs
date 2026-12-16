use std::time::Duration;

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    response::IntoResponse,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::verify_access_token,
    realtime::events::{ClientEvent, ServerEvent},
    state::AppState,
};

#[derive(Debug, Deserialize)]
pub struct WsQuery {
    pub token: Option<String>,
}

pub async fn ws_upgrade_handler(
    ws: WebSocketUpgrade,
    Query(query): Query<WsQuery>,
    State(state): State<AppState>,
) -> AppResult<impl IntoResponse> {
    let token = query
        .token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| AppError::Unauthorized("Missing WebSocket access token.".to_string()))?;

    let claims = verify_access_token(&state.config, token)?;
    if claims.typ.as_deref() == Some("admin") {
        return Err(AppError::Unauthorized(
            "Administrator tokens cannot connect to student WebSocket.".to_string(),
        ));
    }

    let status: Option<(bool, bool)> = sqlx::query_as(
        r#"
        SELECT
            (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW())) AS is_currently_suspended,
            EXISTS(SELECT 1 FROM blocked_emails be WHERE LOWER(be.email) = LOWER(u.email)) AS is_email_blocked
        FROM users u
        WHERE u.id = $1
        "#,
    )
    .bind(claims.sub)
    .fetch_optional(&state.db)
    .await?;

    let Some((is_suspended, is_email_blocked)) = status else {
        return Err(AppError::Unauthorized(
            "User account does not exist.".to_string(),
        ));
    };
    if is_suspended || is_email_blocked {
        return Err(AppError::Forbidden(
            "Account is suspended or email is blocked.".to_string(),
        ));
    }

    let user_id = claims.sub;
    Ok(ws.on_upgrade(move |socket| handle_socket(socket, state, user_id)))
}

async fn handle_socket(socket: WebSocket, state: AppState, user_id: Uuid) {
    let (conn_id, mut rx) = state.ws_hub.register(user_id);
    let _ = sqlx::query("UPDATE users SET last_active_at = NOW() WHERE id = $1")
        .bind(user_id)
        .execute(&state.db)
        .await;

    let (mut ws_sender, mut ws_receiver) = socket.split();

    let send_task = tokio::spawn(async move {
        let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                opt = rx.recv() => {
                    match opt {
                        Some(event) => {
                            match serde_json::to_string(&event) {
                                Ok(text) => {
                                    if ws_sender.send(Message::Text(text.into())).await.is_err() {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(error = %e, "Failed to serialize WS ServerEvent");
                                }
                            }
                        }
                        None => break,
                    }
                }
                _ = heartbeat.tick() => {
                    if ws_sender.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    while let Some(msg_res) = ws_receiver.next().await {
        match msg_res {
            Ok(Message::Text(text)) => {
                if let Ok(event) = serde_json::from_str::<ClientEvent>(&text) {
                    handle_client_event(&state, user_id, event).await;
                }
            }
            Ok(Message::Close(_)) => break,
            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Binary(_)) => {}
            Err(_) => break,
        }
    }

    send_task.abort();
    state.ws_hub.unregister(user_id, conn_id);
}

async fn handle_client_event(state: &AppState, user_id: Uuid, event: ClientEvent) {
    match event {
        ClientEvent::Ping => {
            state.ws_hub.send_to_user(user_id, ServerEvent::pong());
        }
        ClientEvent::TypingStart { chat_id } => {
            if let Some(peer_id) = resolve_chat_peer(state, user_id, &chat_id).await {
                state.ws_hub.send_to_user(
                    peer_id,
                    ServerEvent::new(
                        "chat.typing",
                        serde_json::json!({
                            "chat_id": chat_id,
                            "is_typing": true
                        }),
                    ),
                );
            }
        }
        ClientEvent::TypingStop { chat_id } => {
            if let Some(peer_id) = resolve_chat_peer(state, user_id, &chat_id).await {
                state.ws_hub.send_to_user(
                    peer_id,
                    ServerEvent::new(
                        "chat.typing",
                        serde_json::json!({
                            "chat_id": chat_id,
                            "is_typing": false
                        }),
                    ),
                );
            }
        }
    }
}

async fn resolve_chat_peer(state: &AppState, user_id: Uuid, chat_id: &str) -> Option<Uuid> {
    let conv_id = Uuid::parse_str(chat_id).ok()?;
    let row: Option<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT user_low_id, user_high_id FROM conversations WHERE id = $1 AND (user_low_id = $2 OR user_high_id = $2)",
    )
    .bind(conv_id)
    .bind(user_id)
    .fetch_optional(&state.db)
    .await
    .ok()
    .flatten();

    row.map(|(low, high)| if low == user_id { high } else { low })
}
