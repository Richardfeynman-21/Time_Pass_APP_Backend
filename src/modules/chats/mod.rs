use std::collections::HashMap;

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, patch, post, put},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    idempotency::{
        check_idempotency, hash_request_payload, resolve_idempotency_key, store_idempotency,
    },
    middleware::auth::AuthUser,
    modules::notifications::{enqueue_admin_alert, enqueue_fcm_push, FcmPushRequest},
    pagination::{clamp_limit, Cursor, PaginatedResponse},
    realtime::events::ServerEvent,
    state::AppState,
    utils::{
        compute_initials, format_at_handle, format_duration_label, format_expires_in,
        format_gender_badge, format_time_ago,
    },
};

const ALLOWED_REACTIONS: &[&str] = &["❤️", "😂", "😮", "😢", "👍", "🔥"];

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/chats", get(list_chats))
        .route("/chats/{chat_id}", get(get_chat).delete(delete_chat))
        .route(
            "/chats/{chat_id}/messages",
            get(list_messages).post(send_message),
        )
        .route("/chats/{chat_id}/read", post(mark_read))
        .route(
            "/chats/{chat_id}/messages/{message_id}/reaction",
            put(put_reaction).delete(delete_reaction),
        )
        .route(
            "/chats/{chat_id}/messages/{message_id}/forward",
            post(forward_message),
        )
        .route("/chats/{chat_id}/reveal", post(request_reveal))
        .route("/chats/{chat_id}/mute", patch(mute_chat))
        .route("/chats/{chat_id}/report", post(report_chat))
}

#[derive(Debug, Clone, Serialize)]
pub struct RevealedIdentityDto {
    pub real_name: String,
    pub roll_no: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessageDto {
    pub id: Uuid,
    pub sender_label: String,
    pub is_outbound: bool,
    pub text: String,
    pub timestamp_label: String,
    pub is_system_notice: bool,
    pub reply_to_message_id: Option<Uuid>,
    pub reply_preview_text: Option<String>,
    pub media_url: Option<String>,
    pub audio_url: Option<String>,
    pub audio_duration_label: Option<String>,
    pub reactions: HashMap<String, i64>,
    pub my_reaction: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChatConversationDto {
    pub id: Uuid,
    pub handle: String,
    pub initials: String,
    pub emoji: Option<String>,
    pub image_url: Option<String>,
    pub gender_symbol: &'static str,
    pub gender_label: String,
    pub is_verified: bool,
    pub is_encrypted: bool,
    pub is_expiring: bool,
    pub time_ago: String,
    pub countdown_label: String,
    pub unread_count: i64,
    pub is_read_receipt_shown: bool,
    pub is_muted: bool,
    pub reveal_status: &'static str,
    pub revealed_identity: Option<RevealedIdentityDto>,
    pub messages: Vec<ChatMessageDto>,
    pub next_messages_cursor: Option<String>,
    pub last_message_preview: Option<String>,
}

#[derive(Debug, FromRow)]
#[allow(dead_code)]
struct ConversationRow {
    id: Uuid,
    user_low_id: Uuid,
    user_high_id: Uuid,
    user_low_revealed: bool,
    user_high_revealed: bool,
    user_low_muted: bool,
    user_high_muted: bool,
    user_low_last_read_at: Option<DateTime<Utc>>,
    user_high_last_read_at: Option<DateTime<Utc>>,
    is_expiring: bool,
    expires_at: Option<DateTime<Utc>>,
    last_message_at: DateTime<Utc>,
    last_message_preview: Option<String>,
    peer_handle: Option<String>,
    peer_emoji: String,
    peer_gender: Option<String>,
    peer_is_verified: bool,
    revealed_real_name: Option<String>,
    revealed_roll_no: Option<String>,
    unread_count: i64,
}

#[derive(Debug, FromRow)]
struct MessageRow {
    id: Uuid,
    sender_id: Option<Uuid>,
    text: String,
    is_system_notice: bool,
    reply_to_message_id: Option<Uuid>,
    reply_preview_text: Option<String>,
    media_url: Option<String>,
    audio_url: Option<String>,
    audio_duration_label: Option<String>,
    low_reaction: Option<String>,
    high_reaction: Option<String>,
    created_at: DateTime<Utc>,
    sender_handle: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ListChatsQuery {
    #[serde(default = "default_all")]
    filter: String,
    cursor: Option<String>,
    limit: Option<i64>,
}

fn default_all() -> String {
    "all".to_string()
}

async fn list_chats(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<ListChatsQuery>,
) -> AppResult<Json<PaginatedResponse<ChatConversationDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let filter = match q.filter.as_str() {
        "mutualReveals" | "expiring" => q.filter.as_str(),
        _ => "all",
    };

    // CRITICAL PII GATE: real_name and roll_no are NULLed in SQL unless BOTH flags are TRUE.
    let rows: Vec<ConversationRow> = sqlx::query_as(
        r#"
        SELECT
            c.id, c.user_low_id, c.user_high_id,
            c.user_low_revealed, c.user_high_revealed,
            c.user_low_muted, c.user_high_muted,
            c.user_low_last_read_at, c.user_high_last_read_at,
            c.is_expiring, c.expires_at, c.last_message_at, c.last_message_preview,
            u.handle AS peer_handle,
            u.avatar_emoji AS peer_emoji,
            u.gender AS peer_gender,
            u.is_nitw_student AS peer_is_verified,
            CASE WHEN c.user_low_revealed AND c.user_high_revealed THEN u.real_name ELSE NULL END AS revealed_real_name,
            CASE WHEN c.user_low_revealed AND c.user_high_revealed THEN u.roll_no ELSE NULL END AS revealed_roll_no,
            (
                SELECT COUNT(*)::bigint
                FROM messages m
                WHERE m.conversation_id = c.id
                  AND m.sender_id IS DISTINCT FROM $1
                  AND (
                      (c.user_low_id = $1 AND (c.user_low_last_read_at IS NULL OR m.created_at > c.user_low_last_read_at))
                      OR
                      (c.user_high_id = $1 AND (c.user_high_last_read_at IS NULL OR m.created_at > c.user_high_last_read_at))
                  )
            ) AS unread_count
        FROM conversations c
        JOIN users u ON u.id = CASE WHEN c.user_low_id = $1 THEN c.user_high_id ELSE c.user_low_id END
        WHERE (
            (c.user_low_id = $1 AND NOT c.user_low_deleted)
            OR
            (c.user_high_id = $1 AND NOT c.user_high_deleted)
        )
        AND (
            $2 = 'all'
            OR ($2 = 'mutualReveals' AND c.user_low_revealed AND c.user_high_revealed)
            OR ($2 = 'expiring' AND c.is_expiring)
        )
        AND (NOT $3 OR (c.last_message_at, c.id) < ($4, $5))
        ORDER BY c.last_message_at DESC, c.id DESC
        LIMIT $6
        "#,
    )
    .bind(auth.user_id)
    .bind(filter)
    .bind(has_cur)
    .bind(c_ts)
    .bind(c_id)
    .bind(fetch_limit)
    .fetch_all(&state.db)
    .await?;

    let has_more = rows.len() as i64 > limit;
    let mut trimmed = rows;
    if has_more {
        trimmed.truncate(limit as usize);
    }

    let next_cursor = if has_more {
        trimmed.last().map(|last| {
            Cursor {
                created_at: last.last_message_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    let items = trimmed
        .into_iter()
        .map(|r| map_conversation_dto(r, auth.user_id))
        .collect();

    Ok(Json(PaginatedResponse { items, next_cursor }))
}

#[derive(Debug, Deserialize)]
struct GetChatQuery {
    #[serde(default)]
    mark_read: bool,
}

async fn get_chat(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
    Query(q): Query<GetChatQuery>,
) -> AppResult<Json<ChatConversationDto>> {
    if q.mark_read {
        mark_chat_read_if_unread(&state, auth.user_id, chat_id).await?;
    }
    let dto = fetch_conversation_dto(&state.db, auth.user_id, chat_id).await?;
    Ok(Json(dto))
}

pub async fn fetch_conversation_dto(
    db: &PgPool,
    caller_id: Uuid,
    chat_id: Uuid,
) -> AppResult<ChatConversationDto> {
    let row: ConversationRow = sqlx::query_as(
        r#"
        SELECT
            c.id, c.user_low_id, c.user_high_id,
            c.user_low_revealed, c.user_high_revealed,
            c.user_low_muted, c.user_high_muted,
            c.user_low_last_read_at, c.user_high_last_read_at,
            c.is_expiring, c.expires_at, c.last_message_at, c.last_message_preview,
            u.handle AS peer_handle,
            u.avatar_emoji AS peer_emoji,
            u.gender AS peer_gender,
            u.is_nitw_student AS peer_is_verified,
            CASE WHEN c.user_low_revealed AND c.user_high_revealed THEN u.real_name ELSE NULL END AS revealed_real_name,
            CASE WHEN c.user_low_revealed AND c.user_high_revealed THEN u.roll_no ELSE NULL END AS revealed_roll_no,
            (
                SELECT COUNT(*)::bigint
                FROM messages m
                WHERE m.conversation_id = c.id
                  AND m.sender_id IS DISTINCT FROM $1
                  AND (
                      (c.user_low_id = $1 AND (c.user_low_last_read_at IS NULL OR m.created_at > c.user_low_last_read_at))
                      OR
                      (c.user_high_id = $1 AND (c.user_high_last_read_at IS NULL OR m.created_at > c.user_high_last_read_at))
                  )
            ) AS unread_count
        FROM conversations c
        JOIN users u ON u.id = CASE WHEN c.user_low_id = $1 THEN c.user_high_id ELSE c.user_low_id END
        WHERE c.id = $2
          AND (
              (c.user_low_id = $1 AND NOT c.user_low_deleted)
              OR
              (c.user_high_id = $1 AND NOT c.user_high_deleted)
          )
        "#,
    )
    .bind(caller_id)
    .bind(chat_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| AppError::NotFound("Conversation not found.".to_string()))?;

    Ok(map_conversation_dto(row, caller_id))
}

fn compute_reveal_status(self_revealed: bool, peer_revealed: bool) -> &'static str {
    match (self_revealed, peer_revealed) {
        (true, true) => "mutuallyRevealed",
        (true, false) => "selfRequested",
        (false, true) => "peerRequested",
        (false, false) => "anonymous",
    }
}

fn map_conversation_dto(r: ConversationRow, caller_id: Uuid) -> ChatConversationDto {
    let caller_is_low = r.user_low_id == caller_id;
    let (self_revealed, peer_revealed) = if caller_is_low {
        (r.user_low_revealed, r.user_high_revealed)
    } else {
        (r.user_high_revealed, r.user_low_revealed)
    };
    let reveal_status = compute_reveal_status(self_revealed, peer_revealed);
    let revealed_identity = if reveal_status == "mutuallyRevealed" {
        r.revealed_real_name.map(|real_name| RevealedIdentityDto {
            real_name,
            roll_no: r.revealed_roll_no.unwrap_or_default(),
        })
    } else {
        None
    };

    let is_muted = if caller_is_low {
        r.user_low_muted
    } else {
        r.user_high_muted
    };

    let peer_last_read = if caller_is_low {
        r.user_high_last_read_at
    } else {
        r.user_low_last_read_at
    };
    let is_read_receipt_shown = peer_last_read.is_some_and(|t| t >= r.last_message_at);

    let handle = format_at_handle(r.peer_handle.as_deref());
    let initials = compute_initials(&handle);
    let countdown_label = format_expires_in(r.expires_at).unwrap_or_default();
    let (gender_label, gender_symbol) = format_gender_badge(r.peer_gender.as_deref());

    ChatConversationDto {
        id: r.id,
        handle,
        initials,
        emoji: Some(r.peer_emoji),
        image_url: None,
        gender_symbol,
        gender_label,
        is_verified: r.peer_is_verified,
        is_encrypted: true,
        is_expiring: r.is_expiring,
        time_ago: format_time_ago(r.last_message_at),
        countdown_label,
        unread_count: r.unread_count,
        is_read_receipt_shown,
        is_muted,
        reveal_status,
        revealed_identity,
        messages: Vec::new(),
        next_messages_cursor: None,
        last_message_preview: r.last_message_preview,
    }
}

#[derive(Debug, Deserialize)]
struct MessagesQuery {
    cursor: Option<String>,
    limit: Option<i64>,
    #[serde(default)]
    mark_read: bool,
}

async fn list_messages(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
    Query(q): Query<MessagesQuery>,
) -> AppResult<Json<PaginatedResponse<ChatMessageDto>>> {
    if q.mark_read {
        mark_chat_read_if_unread(&state, auth.user_id, chat_id).await?;
    }
    let (_, _, caller_is_low) = ensure_chat_participant_side(&state.db, auth.user_id, chat_id).await?;

    let limit = clamp_limit(q.limit, 50, 100);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<MessageRow> = sqlx::query_as(
        r#"
        SELECT
            m.id, m.sender_id, m.text, m.is_system_notice,
            m.reply_to_message_id, r.text AS reply_preview_text,
            m.media_url, m.audio_url, m.audio_duration_label,
            m.low_reaction, m.high_reaction, m.created_at,
            u.handle AS sender_handle
        FROM messages m
        LEFT JOIN messages r ON r.id = m.reply_to_message_id
        LEFT JOIN users u ON u.id = m.sender_id
        WHERE m.conversation_id = $1
          AND (NOT $2 OR (m.created_at, m.id) < ($3, $4))
        ORDER BY m.created_at DESC, m.id DESC
        LIMIT $5
        "#,
    )
    .bind(chat_id)
    .bind(has_cur)
    .bind(c_ts)
    .bind(c_id)
    .bind(fetch_limit)
    .fetch_all(&state.db)
    .await?;

    let has_more = rows.len() as i64 > limit;
    let mut trimmed = rows;
    if has_more {
        trimmed.truncate(limit as usize);
    }

    // Oldest element in trimmed (since ordered DESC) is the cursor for loading even older messages
    let next_cursor = if has_more {
        trimmed.last().map(|oldest| {
            Cursor {
                created_at: oldest.created_at,
                id: oldest.id,
            }
            .encode()
        })
    } else {
        None
    };

    // Reverse to chronological order (oldest -> newest)
    trimmed.reverse();

    let items = trimmed
        .into_iter()
        .map(|m| {
            let is_outbound = m.sender_id == Some(auth.user_id);
            let sender_label = if m.is_system_notice {
                "System".to_string()
            } else if is_outbound {
                "You".to_string()
            } else {
                format_at_handle(m.sender_handle.as_deref())
            };
            let reactions = build_reaction_counts(m.low_reaction.as_deref(), m.high_reaction.as_deref());
            let my_reaction = if caller_is_low {
                m.low_reaction
            } else {
                m.high_reaction
            };
            ChatMessageDto {
                id: m.id,
                sender_label,
                is_outbound,
                text: m.text,
                timestamp_label: m.created_at.format("%H:%M").to_string(),
                is_system_notice: m.is_system_notice,
                reply_to_message_id: m.reply_to_message_id,
                reply_preview_text: m.reply_preview_text,
                media_url: m.media_url,
                audio_url: m.audio_url,
                audio_duration_label: m.audio_duration_label,
                reactions,
                my_reaction,
            }
        })
        .collect();

    Ok(Json(PaginatedResponse { items, next_cursor }))
}

#[derive(Debug, Deserialize)]
struct SendMessageRequest {
    #[serde(default)]
    text: String,
    #[serde(default)]
    reply_to_message_id: Option<Uuid>,
    #[serde(default)]
    media_id: Option<String>,
    #[serde(default)]
    audio_media_id: Option<String>,
    #[serde(default)]
    client_nonce: Option<String>,
}

async fn send_message(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
    headers: HeaderMap,
    Json(req): Json<SendMessageRequest>,
) -> AppResult<(StatusCode, Json<ChatMessageDto>)> {
    let idempotency_key = resolve_idempotency_key(&headers, req.client_nonce.as_deref())?;
    let text = req.text.trim();
    if text.is_empty() && req.media_id.is_none() && req.audio_media_id.is_none() {
        return Err(AppError::validation(
            "Message must include text, media, or audio.",
        ));
    }

    let (peer_id, peer_muted) = ensure_chat_participant(&state.db, auth.user_id, chat_id).await?;
    let scope = format!("POST:/chats/{chat_id}/messages");
    let request_hash = if idempotency_key.is_some() {
        hash_request_payload(&(
            text,
            req.reply_to_message_id,
            &req.media_id,
            &req.audio_media_id,
        ))?
    } else {
        String::new()
    };

    let mut tx = state.db.begin().await?;

    if let Some(ref key) = idempotency_key {
        if let Some(cached) =
            check_idempotency::<ChatMessageDto>(&mut tx, auth.user_id, &scope, key, &request_hash)
                .await?
        {
            return Ok(cached);
        }
    }

    let mut media_url: Option<String> = None;
    if let Some(ref mid) = req.media_id {
        let url: Option<String> = sqlx::query_scalar(
            "SELECT public_url FROM media_assets WHERE id = $1 AND user_id = $2",
        )
        .bind(mid)
        .bind(auth.user_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(url) = url else {
            return Err(AppError::validation_field("media_id", "Media asset not found."));
        };
        media_url = Some(url);
        sqlx::query("UPDATE media_assets SET attached_at = NOW() WHERE id = $1")
            .bind(mid)
            .execute(&mut *tx)
            .await?;
    }

    let mut audio_url: Option<String> = None;
    let mut audio_duration_label: Option<String> = None;
    if let Some(ref aid) = req.audio_media_id {
        let row: Option<(String, Option<i32>)> = sqlx::query_as(
            "SELECT public_url, duration_seconds FROM media_assets WHERE id = $1 AND user_id = $2 AND purpose = 'whisper_audio'",
        )
        .bind(aid)
        .bind(auth.user_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((url, dur)) = row else {
            return Err(AppError::validation_field(
                "audio_media_id",
                "Audio asset not found.",
            ));
        };
        audio_url = Some(url);
        audio_duration_label = dur.map(format_duration_label);
        sqlx::query("UPDATE media_assets SET attached_at = NOW() WHERE id = $1")
            .bind(aid)
            .execute(&mut *tx)
            .await?;
    }

    let mut reply_preview_text: Option<String> = None;
    if let Some(rid) = req.reply_to_message_id {
        let rtxt: Option<String> = sqlx::query_scalar(
            "SELECT text FROM messages WHERE id = $1 AND conversation_id = $2",
        )
        .bind(rid)
        .bind(chat_id)
        .fetch_optional(&mut *tx)
        .await?;
        reply_preview_text = rtxt;
    }

    let (msg_id, msg_created_at): (Uuid, DateTime<Utc>) = sqlx::query_as(
        r#"
        INSERT INTO messages (
            conversation_id, sender_id, text, is_system_notice,
            reply_to_message_id, media_id, media_url,
            audio_media_id, audio_url, audio_duration_label
        )
        VALUES ($1, $2, $3, FALSE, $4, $5, $6, $7, $8, $9)
        RETURNING id, created_at
        "#,
    )
    .bind(chat_id)
    .bind(auth.user_id)
    .bind(text)
    .bind(req.reply_to_message_id)
    .bind(&req.media_id)
    .bind(&media_url)
    .bind(&req.audio_media_id)
    .bind(&audio_url)
    .bind(&audio_duration_label)
    .fetch_one(&mut *tx)
    .await?;

    let preview = if !text.is_empty() {
        text.chars().take(80).collect::<String>()
    } else if audio_url.is_some() {
        "🎙️ Voice note".to_string()
    } else {
        "📷 Photo".to_string()
    };

    sqlx::query(
        r#"
        UPDATE conversations
        SET last_message_at = NOW(),
            last_message_preview = $2,
            user_low_deleted = FALSE,
            user_high_deleted = FALSE
        WHERE id = $1
        "#,
    )
    .bind(chat_id)
    .bind(&preview)
    .execute(&mut *tx)
    .await?;

    let sender_handle: Option<String> =
        sqlx::query_scalar("SELECT handle FROM users WHERE id = $1")
            .bind(auth.user_id)
            .fetch_optional(&mut *tx)
            .await?
            .flatten();

    let timestamp_label = msg_created_at.format("%H:%M").to_string();
    let outbound_dto = ChatMessageDto {
        id: msg_id,
        sender_label: "You".to_string(),
        is_outbound: true,
        text: text.to_string(),
        timestamp_label: timestamp_label.clone(),
        is_system_notice: false,
        reply_to_message_id: req.reply_to_message_id,
        reply_preview_text: reply_preview_text.clone(),
        media_url: media_url.clone(),
        audio_url: audio_url.clone(),
        audio_duration_label: audio_duration_label.clone(),
        reactions: HashMap::new(),
        my_reaction: None,
    };

    if let Some(ref key) = idempotency_key {
        store_idempotency(
            &mut tx,
            auth.user_id,
            &scope,
            key,
            &request_hash,
            StatusCode::CREATED,
            &outbound_dto,
        )
        .await?;
    }

    tx.commit().await?;

    let peer_label = format_at_handle(sender_handle.as_deref());
    let inbound_dto = ChatMessageDto {
        id: msg_id,
        sender_label: peer_label.clone(),
        is_outbound: false,
        text: text.to_string(),
        timestamp_label,
        is_system_notice: false,
        reply_to_message_id: req.reply_to_message_id,
        reply_preview_text,
        media_url,
        audio_url,
        audio_duration_label,
        reactions: HashMap::new(),
        my_reaction: None,
    };

    state.ws_hub.send_to_user(
        peer_id,
        ServerEvent::new(
            "chat.message.created",
            json!({
                "chat_id": chat_id,
                "message": inbound_dto,
            }),
        ),
    );

    // Enqueue FCM push ONLY if peer is offline in WsHub and has not muted this chat
    if !state.ws_hub.is_user_online(peer_id) && !peer_muted {
        let _ = enqueue_fcm_push(
            &state.db,
            &state.notif_notify,
            FcmPushRequest {
                recipient_user_id: peer_id,
                category: "chat_message".to_string(),
                channel_id: "messages".to_string(),
                title: peer_label,
                body: preview,
                route: format!("/messages/{chat_id}"),
                entity_id: Some(msg_id.to_string()),
                chat_id: Some(chat_id.to_string()),
                run_at: None,
            },
        )
        .await;
    }

    Ok((StatusCode::CREATED, Json(outbound_dto)))
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct MarkReadRequest {
    #[serde(default)]
    last_read_message_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
struct MarkReadResponse {
    unread_count: i64,
}

async fn mark_read(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
    _body: Option<Json<MarkReadRequest>>,
) -> AppResult<Json<MarkReadResponse>> {
    mark_chat_read_if_unread(&state, auth.user_id, chat_id).await?;
    Ok(Json(MarkReadResponse { unread_count: 0 }))
}

#[derive(Debug, FromRow)]
struct MarkReadConvRow {
    user_low_id: Uuid,
    user_high_id: Uuid,
    user_low_last_read_at: Option<DateTime<Utc>>,
    user_high_last_read_at: Option<DateTime<Utc>>,
}

/// Marks a conversation as read for `user_id` under a row lock and emits `chat.read` to the peer
/// only if there were actually unread messages, making concurrent/repeated read calls a safe no-op.
async fn mark_chat_read_if_unread(
    state: &AppState,
    user_id: Uuid,
    chat_id: Uuid,
) -> AppResult<()> {
    let mut tx = state.db.begin().await?;

    let conv: Option<MarkReadConvRow> = sqlx::query_as(
        r#"
        SELECT user_low_id, user_high_id, user_low_last_read_at, user_high_last_read_at
        FROM conversations
        WHERE id = $1
          AND (
              (user_low_id = $2 AND NOT user_low_deleted)
              OR
              (user_high_id = $2 AND NOT user_high_deleted)
          )
        FOR UPDATE
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(conv) = conv else {
        return Err(AppError::NotFound("Conversation not found.".to_string()));
    };

    let caller_is_low = conv.user_low_id == user_id;
    let peer_id = if caller_is_low {
        conv.user_high_id
    } else {
        conv.user_low_id
    };
    let caller_last_read_at = if caller_is_low {
        conv.user_low_last_read_at
    } else {
        conv.user_high_last_read_at
    };

    let latest_unread_at: Option<DateTime<Utc>> = sqlx::query_scalar(
        r#"
        SELECT MAX(created_at)
        FROM messages
        WHERE conversation_id = $1
          AND sender_id IS DISTINCT FROM $2
          AND ($3::timestamptz IS NULL OR created_at > $3)
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .bind(caller_last_read_at)
    .fetch_one(&mut *tx)
    .await?;

    let Some(max_unread_at) = latest_unread_at else {
        tx.commit().await?;
        return Ok(());
    };

    let read_at = Utc::now().max(max_unread_at);
    sqlx::query(
        r#"
        UPDATE conversations
        SET
            user_low_last_read_at = CASE WHEN user_low_id = $2 THEN $3 ELSE user_low_last_read_at END,
            user_high_last_read_at = CASE WHEN user_high_id = $2 THEN $3 ELSE user_high_last_read_at END
        WHERE id = $1
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .bind(read_at)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    state.ws_hub.send_to_user(
        peer_id,
        ServerEvent::new(
            "chat.read",
            json!({
                "chat_id": chat_id,
                "read_at": read_at.to_rfc3339(),
            }),
        ),
    );

    Ok(())
}

#[derive(Debug, Deserialize)]
struct ReactionRequest {
    emoji: String,
}

#[derive(Debug, Serialize)]
struct ReactionResponse {
    message_id: Uuid,
    reactions: HashMap<String, i64>,
}

async fn put_reaction(
    auth: AuthUser,
    State(state): State<AppState>,
    Path((chat_id, message_id)): Path<(Uuid, Uuid)>,
    Json(req): Json<ReactionRequest>,
) -> AppResult<Json<ReactionResponse>> {
    let emoji = req.emoji.trim();
    if !ALLOWED_REACTIONS.contains(&emoji) {
        return Err(AppError::validation_field("emoji", "Unsupported reaction emoji."));
    }

    let (peer_id, _, caller_is_low) =
        ensure_chat_participant_side(&state.db, auth.user_id, chat_id).await?;

    let updated: Option<(Option<String>, Option<String>)> = if caller_is_low {
        sqlx::query_as(
            "UPDATE messages SET low_reaction = $3 WHERE id = $1 AND conversation_id = $2 RETURNING low_reaction, high_reaction",
        )
        .bind(message_id)
        .bind(chat_id)
        .bind(emoji)
        .fetch_optional(&state.db)
        .await?
    } else {
        sqlx::query_as(
            "UPDATE messages SET high_reaction = $3 WHERE id = $1 AND conversation_id = $2 RETURNING low_reaction, high_reaction",
        )
        .bind(message_id)
        .bind(chat_id)
        .bind(emoji)
        .fetch_optional(&state.db)
        .await?
    };

    let Some((low_r, high_r)) = updated else {
        return Err(AppError::NotFound("Message not found.".to_string()));
    };
    let reactions = build_reaction_counts(low_r.as_deref(), high_r.as_deref());

    state.ws_hub.send_to_user(
        peer_id,
        ServerEvent::new(
            "chat.reaction.updated",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "reactions": reactions,
            }),
        ),
    );

    Ok(Json(ReactionResponse {
        message_id,
        reactions,
    }))
}

async fn delete_reaction(
    auth: AuthUser,
    State(state): State<AppState>,
    Path((chat_id, message_id)): Path<(Uuid, Uuid)>,
) -> AppResult<StatusCode> {
    let (peer_id, _, caller_is_low) =
        ensure_chat_participant_side(&state.db, auth.user_id, chat_id).await?;

    let updated: Option<(Option<String>, Option<String>)> = if caller_is_low {
        sqlx::query_as(
            "UPDATE messages SET low_reaction = NULL WHERE id = $1 AND conversation_id = $2 RETURNING low_reaction, high_reaction",
        )
        .bind(message_id)
        .bind(chat_id)
        .fetch_optional(&state.db)
        .await?
    } else {
        sqlx::query_as(
            "UPDATE messages SET high_reaction = NULL WHERE id = $1 AND conversation_id = $2 RETURNING low_reaction, high_reaction",
        )
        .bind(message_id)
        .bind(chat_id)
        .fetch_optional(&state.db)
        .await?
    };

    let Some((low_r, high_r)) = updated else {
        return Err(AppError::NotFound("Message not found.".to_string()));
    };
    let reactions = build_reaction_counts(low_r.as_deref(), high_r.as_deref());

    state.ws_hub.send_to_user(
        peer_id,
        ServerEvent::new(
            "chat.reaction.updated",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "reactions": reactions,
            }),
        ),
    );

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
struct ForwardRequest {
    target_chat_id: Uuid,
    #[serde(default)]
    client_nonce: Option<String>,
}

async fn forward_message(
    auth: AuthUser,
    State(state): State<AppState>,
    Path((chat_id, message_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    Json(req): Json<ForwardRequest>,
) -> AppResult<(StatusCode, Json<ChatMessageDto>)> {
    let idempotency_key = resolve_idempotency_key(&headers, req.client_nonce.as_deref())?;
    ensure_chat_participant(&state.db, auth.user_id, chat_id).await?;
    let (target_peer_id, target_peer_muted) =
        ensure_chat_participant(&state.db, auth.user_id, req.target_chat_id).await?;

    let scope = format!("POST:/chats/{chat_id}/messages/{message_id}/forward");
    let request_hash = if idempotency_key.is_some() {
        hash_request_payload(&req.target_chat_id)?
    } else {
        String::new()
    };

    let mut tx = state.db.begin().await?;

    if let Some(ref key) = idempotency_key {
        if let Some(cached) =
            check_idempotency::<ChatMessageDto>(&mut tx, auth.user_id, &scope, key, &request_hash)
                .await?
        {
            return Ok(cached);
        }
    }

    let orig: Option<(String, Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT text, media_url, audio_url, audio_duration_label FROM messages WHERE id = $1 AND conversation_id = $2",
    )
    .bind(message_id)
    .bind(chat_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((text, media_url, audio_url, audio_duration_label)) = orig else {
        return Err(AppError::NotFound("Message not found.".to_string()));
    };

    let (new_msg_id, msg_created_at): (Uuid, DateTime<Utc>) = sqlx::query_as(
        r#"
        INSERT INTO messages (
            conversation_id, sender_id, text, is_system_notice,
            media_url, audio_url, audio_duration_label
        )
        VALUES ($1, $2, $3, FALSE, $4, $5, $6)
        RETURNING id, created_at
        "#,
    )
    .bind(req.target_chat_id)
    .bind(auth.user_id)
    .bind(&text)
    .bind(&media_url)
    .bind(&audio_url)
    .bind(&audio_duration_label)
    .fetch_one(&mut *tx)
    .await?;

    let preview = if !text.is_empty() {
        text.chars().take(80).collect::<String>()
    } else if audio_url.is_some() {
        "🎙️ Forwarded voice note".to_string()
    } else {
        "📷 Forwarded photo".to_string()
    };

    sqlx::query(
        r#"
        UPDATE conversations
        SET last_message_at = NOW(),
            last_message_preview = $2,
            user_low_deleted = FALSE,
            user_high_deleted = FALSE
        WHERE id = $1
        "#,
    )
    .bind(req.target_chat_id)
    .bind(&preview)
    .execute(&mut *tx)
    .await?;

    let sender_handle: Option<String> = sqlx::query_scalar("SELECT handle FROM users WHERE id = $1")
        .bind(auth.user_id)
        .fetch_optional(&mut *tx)
        .await?
        .flatten();

    let timestamp_label = msg_created_at.format("%H:%M").to_string();
    let outbound = ChatMessageDto {
        id: new_msg_id,
        sender_label: "You".to_string(),
        is_outbound: true,
        text: text.clone(),
        timestamp_label: timestamp_label.clone(),
        is_system_notice: false,
        reply_to_message_id: None,
        reply_preview_text: None,
        media_url: media_url.clone(),
        audio_url: audio_url.clone(),
        audio_duration_label: audio_duration_label.clone(),
        reactions: HashMap::new(),
        my_reaction: None,
    };

    if let Some(ref key) = idempotency_key {
        store_idempotency(
            &mut tx,
            auth.user_id,
            &scope,
            key,
            &request_hash,
            StatusCode::CREATED,
            &outbound,
        )
        .await?;
    }

    tx.commit().await?;

    let peer_label = format_at_handle(sender_handle.as_deref());
    let inbound = ChatMessageDto {
        id: new_msg_id,
        sender_label: peer_label.clone(),
        is_outbound: false,
        text,
        timestamp_label,
        is_system_notice: false,
        reply_to_message_id: None,
        reply_preview_text: None,
        media_url,
        audio_url,
        audio_duration_label,
        reactions: HashMap::new(),
        my_reaction: None,
    };

    state.ws_hub.send_to_user(
        target_peer_id,
        ServerEvent::new(
            "chat.message.created",
            json!({
                "chat_id": req.target_chat_id,
                "message": inbound,
            }),
        ),
    );

    if !state.ws_hub.is_user_online(target_peer_id) && !target_peer_muted {
        let _ = enqueue_fcm_push(
            &state.db,
            &state.notif_notify,
            FcmPushRequest {
                recipient_user_id: target_peer_id,
                category: "chat_message".to_string(),
                channel_id: "messages".to_string(),
                title: peer_label,
                body: preview,
                route: format!("/messages/{}", req.target_chat_id),
                entity_id: Some(new_msg_id.to_string()),
                chat_id: Some(req.target_chat_id.to_string()),
                run_at: None,
            },
        )
        .await;
    }

    Ok((StatusCode::CREATED, Json(outbound)))
}

#[derive(Debug, Deserialize)]
struct RevealRequest {
    #[serde(default = "default_true")]
    accept: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Serialize)]
struct RevealResponse {
    reveal_status: &'static str,
    revealed_identity: Option<RevealedIdentityDto>,
    system_message: Option<ChatMessageDto>,
}

#[derive(Debug, FromRow)]
struct RevealConvRow {
    user_low_id: Uuid,
    user_high_id: Uuid,
    user_low_revealed: bool,
    user_high_revealed: bool,
    user_low_muted: bool,
    user_high_muted: bool,
}

async fn request_reveal(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
    Json(req): Json<RevealRequest>,
) -> AppResult<Json<RevealResponse>> {
    if !req.accept {
        return Err(AppError::validation_field(
            "accept",
            "accept must be true to consent to mutual reveal.",
        ));
    }

    let mut tx = state.db.begin().await?;

    let conv: Option<RevealConvRow> = sqlx::query_as(
        r#"
        SELECT user_low_id, user_high_id, user_low_revealed, user_high_revealed, user_low_muted, user_high_muted
        FROM conversations
        WHERE id = $1
          AND (
              (user_low_id = $2 AND NOT user_low_deleted)
              OR
              (user_high_id = $2 AND NOT user_high_deleted)
          )
        FOR UPDATE
        "#,
    )
    .bind(chat_id)
    .bind(auth.user_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(mut conv) = conv else {
        return Err(AppError::NotFound("Conversation not found.".to_string()));
    };

    let caller_is_low = auth.user_id == conv.user_low_id;
    let peer_id = if caller_is_low {
        conv.user_high_id
    } else {
        conv.user_low_id
    };
    let peer_muted = if caller_is_low {
        conv.user_high_muted
    } else {
        conv.user_low_muted
    };

    let already_self_revealed = if caller_is_low {
        conv.user_low_revealed
    } else {
        conv.user_high_revealed
    };

    if already_self_revealed {
        let mutually_revealed = conv.user_low_revealed && conv.user_high_revealed;
        let caller_status = compute_reveal_status(true, mutually_revealed);
        let caller_revealed_identity = if mutually_revealed {
            let (real_name, roll_no): (String, String) =
                sqlx::query_as("SELECT real_name, roll_no FROM users WHERE id = $1")
                    .bind(peer_id)
                    .fetch_one(&mut *tx)
                    .await?;
            Some(RevealedIdentityDto { real_name, roll_no })
        } else {
            None
        };

        tx.commit().await?;
        return Ok(Json(RevealResponse {
            reveal_status: caller_status,
            revealed_identity: caller_revealed_identity,
            system_message: None,
        }));
    }

    if caller_is_low {
        conv.user_low_revealed = true;
        sqlx::query("UPDATE conversations SET user_low_revealed = TRUE WHERE id = $1")
            .bind(chat_id)
            .execute(&mut *tx)
            .await?;
    } else {
        conv.user_high_revealed = true;
        sqlx::query("UPDATE conversations SET user_high_revealed = TRUE WHERE id = $1")
            .bind(chat_id)
            .execute(&mut *tx)
            .await?;
    }

    let mutually_revealed = conv.user_low_revealed && conv.user_high_revealed;
    let notice_text = if mutually_revealed {
        "Mutual Reveal complete! You can now see each other's verified campus identity."
    } else {
        "Identity reveal requested. Waiting for mutual confirmation."
    };

    let (sys_msg_id, sys_created_at): (Uuid, DateTime<Utc>) = sqlx::query_as(
        r#"
        INSERT INTO messages (conversation_id, sender_id, text, is_system_notice)
        VALUES ($1, NULL, $2, TRUE)
        RETURNING id, created_at
        "#,
    )
    .bind(chat_id)
    .bind(notice_text)
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE conversations
        SET last_message_at = NOW(),
            last_message_preview = $2,
            user_low_deleted = FALSE,
            user_high_deleted = FALSE
        WHERE id = $1
        "#,
    )
    .bind(chat_id)
    .bind(notice_text)
    .execute(&mut *tx)
    .await?;

    let mut caller_revealed_identity: Option<RevealedIdentityDto> = None;
    let mut peer_revealed_identity: Option<RevealedIdentityDto> = None;

    if mutually_revealed {
        let (peer_name, peer_roll): (String, String) =
            sqlx::query_as("SELECT real_name, roll_no FROM users WHERE id = $1")
                .bind(peer_id)
                .fetch_one(&mut *tx)
                .await?;
        caller_revealed_identity = Some(RevealedIdentityDto {
            real_name: peer_name,
            roll_no: peer_roll,
        });

        let (caller_name, caller_roll): (String, String) =
            sqlx::query_as("SELECT real_name, roll_no FROM users WHERE id = $1")
                .bind(auth.user_id)
                .fetch_one(&mut *tx)
                .await?;
        peer_revealed_identity = Some(RevealedIdentityDto {
            real_name: caller_name,
            roll_no: caller_roll,
        });
    }

    tx.commit().await?;

    let sys_msg = ChatMessageDto {
        id: sys_msg_id,
        sender_label: "System".to_string(),
        is_outbound: false,
        text: notice_text.to_string(),
        timestamp_label: sys_created_at.format("%H:%M").to_string(),
        is_system_notice: true,
        reply_to_message_id: None,
        reply_preview_text: None,
        media_url: None,
        audio_url: None,
        audio_duration_label: None,
        reactions: HashMap::new(),
        my_reaction: None,
    };

    let caller_status = compute_reveal_status(true, mutually_revealed);
    let peer_status = compute_reveal_status(mutually_revealed, true);

    state.ws_hub.send_to_user(
        peer_id,
        ServerEvent::new(
            "chat.reveal.updated",
            json!({
                "chat_id": chat_id,
                "reveal_status": peer_status,
                "revealed_identity": peer_revealed_identity,
                "system_message": sys_msg,
            }),
        ),
    );

    if !peer_muted {
        let (title, body) = if mutually_revealed {
            (
                "Mutual Reveal Unlocked!".to_string(),
                "You and your match mutually revealed your verified campus identities.".to_string(),
            )
        } else {
            (
                "Mutual Reveal Request".to_string(),
                "Your match wants to mutually reveal identities.".to_string(),
            )
        };
        let _ = enqueue_fcm_push(
            &state.db,
            &state.notif_notify,
            FcmPushRequest {
                recipient_user_id: peer_id,
                category: "mutual_reveal".to_string(),
                channel_id: "messages".to_string(),
                title,
                body,
                route: format!("/messages/{chat_id}"),
                entity_id: Some(chat_id.to_string()),
                chat_id: Some(chat_id.to_string()),
                run_at: None,
            },
        )
        .await;
    }

    Ok(Json(RevealResponse {
        reveal_status: caller_status,
        revealed_identity: caller_revealed_identity,
        system_message: Some(sys_msg),
    }))
}

#[derive(Debug, Deserialize, Serialize)]
struct MuteChatPayload {
    is_muted: bool,
}

async fn mute_chat(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
    Json(req): Json<MuteChatPayload>,
) -> AppResult<Json<MuteChatPayload>> {
    let updated: Option<Uuid> = sqlx::query_scalar(
        r#"
        UPDATE conversations
        SET
            user_low_muted = CASE WHEN user_low_id = $2 THEN $3 ELSE user_low_muted END,
            user_high_muted = CASE WHEN user_high_id = $2 THEN $3 ELSE user_high_muted END
        WHERE id = $1
          AND (
              (user_low_id = $2 AND NOT user_low_deleted)
              OR
              (user_high_id = $2 AND NOT user_high_deleted)
          )
        RETURNING id
        "#,
    )
    .bind(chat_id)
    .bind(auth.user_id)
    .bind(req.is_muted)
    .fetch_optional(&state.db)
    .await?;

    if updated.is_none() {
        return Err(AppError::NotFound("Conversation not found.".to_string()));
    }

    Ok(Json(MuteChatPayload {
        is_muted: req.is_muted,
    }))
}

async fn delete_chat(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
) -> AppResult<StatusCode> {
    let deleted_flags: Option<(bool, bool)> = sqlx::query_as(
        r#"
        UPDATE conversations
        SET
            user_low_deleted = CASE WHEN user_low_id = $2 THEN TRUE ELSE user_low_deleted END,
            user_high_deleted = CASE WHEN user_high_id = $2 THEN TRUE ELSE user_high_deleted END
        WHERE id = $1
          AND (
              (user_low_id = $2 AND NOT user_low_deleted)
              OR
              (user_high_id = $2 AND NOT user_high_deleted)
          )
        RETURNING user_low_deleted, user_high_deleted
        "#,
    )
    .bind(chat_id)
    .bind(auth.user_id)
    .fetch_optional(&state.db)
    .await?;

    let Some((low_deleted, high_deleted)) = deleted_flags else {
        return Err(AppError::NotFound("Conversation not found.".to_string()));
    };

    if low_deleted && high_deleted {
        sqlx::query("DELETE FROM conversations WHERE id = $1")
            .bind(chat_id)
            .execute(&state.db)
            .await?;
    }

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
struct ReportChatRequest {
    #[serde(default)]
    message_id: Option<Uuid>,
    reason: String,
}

#[derive(Debug, Serialize)]
struct ReportChatResponse {
    reported: bool,
}

async fn report_chat(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(chat_id): Path<Uuid>,
    Json(req): Json<ReportChatRequest>,
) -> AppResult<Json<ReportChatResponse>> {
    let (peer_id, _) = ensure_chat_participant(&state.db, auth.user_id, chat_id).await?;
    let reason = req.reason.trim();
    if reason.is_empty() {
        return Err(AppError::validation_field("reason", "Reason is required."));
    }

    sqlx::query(
        r#"
        INSERT INTO moderation_reports (target_type, target_id, reporter_id, message_id, reason)
        VALUES ('chat', $1, $2, $3, $4)
        "#,
    )
    .bind(chat_id)
    .bind(auth.user_id)
    .bind(req.message_id)
    .bind(reason)
    .execute(&state.db)
    .await?;

    let is_urgent = reason.eq_ignore_ascii_case("doxxing") || reason.eq_ignore_ascii_case("harassment");
    let prefix = if is_urgent { "[URGENT]" } else { "[Alert]" };

    enqueue_admin_alert(
        &state.db,
        &state.config,
        &state.notif_notify,
        "chat_report",
        Some(&format!("chat_report:{chat_id}")),
        &format!("{prefix} Chat Reported: {chat_id}"),
        &format!(
            "Conversation: {chat_id}\nReporter: {}\nReported Peer: {peer_id}\nMessage ID: {}\nReason: {reason}",
            auth.user_id,
            req.message_id
                .map(|m| m.to_string())
                .unwrap_or_else(|| "None".to_string())
        ),
        json!({
            "conversation_id": chat_id,
            "reporter_id": auth.user_id,
            "peer_id": peer_id,
            "message_id": req.message_id,
            "reason": reason,
        }),
    )
    .await?;

    Ok(Json(ReportChatResponse { reported: true }))
}

async fn ensure_chat_participant(
    db: &PgPool,
    user_id: Uuid,
    chat_id: Uuid,
) -> AppResult<(Uuid, bool)> {
    let (peer_id, peer_muted, _) = ensure_chat_participant_side(db, user_id, chat_id).await?;
    Ok((peer_id, peer_muted))
}

async fn ensure_chat_participant_side(
    db: &PgPool,
    user_id: Uuid,
    chat_id: Uuid,
) -> AppResult<(Uuid, bool, bool)> {
    let row: Option<(Uuid, Uuid, bool, bool)> = sqlx::query_as(
        r#"
        SELECT user_low_id, user_high_id, user_low_muted, user_high_muted
        FROM conversations
        WHERE id = $1
          AND (
              (user_low_id = $2 AND NOT user_low_deleted)
              OR
              (user_high_id = $2 AND NOT user_high_deleted)
          )
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .fetch_optional(db)
    .await?;

    let Some((low, high, low_muted, high_muted)) = row else {
        return Err(AppError::NotFound("Conversation not found.".to_string()));
    };

    if low == user_id {
        Ok((high, high_muted, true))
    } else {
        Ok((low, low_muted, false))
    }
}

fn build_reaction_counts(low: Option<&str>, high: Option<&str>) -> HashMap<String, i64> {
    let mut map = HashMap::new();
    if let Some(e) = low.filter(|s| !s.is_empty()) {
        *map.entry(e.to_string()).or_insert(0) += 1;
    }
    if let Some(e) = high.filter(|s| !s.is_empty()) {
        *map.entry(e.to_string()).or_insert(0) += 1;
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_and_request_dtos_remain_backward_compatible() {
        let get_default: GetChatQuery = serde_json::from_str("{}").unwrap();
        assert!(!get_default.mark_read);

        let get_mark: GetChatQuery = serde_json::from_str(r#"{"mark_read": true}"#).unwrap();
        assert!(get_mark.mark_read);

        let msg_q: MessagesQuery = serde_json::from_str("{}").unwrap();
        assert!(!msg_q.mark_read);

        let send_req: SendMessageRequest = serde_json::from_str(r#"{"text":"hi"}"#).unwrap();
        assert_eq!(send_req.text, "hi");
        assert!(send_req.client_nonce.is_none());

        let send_nonce: SendMessageRequest =
            serde_json::from_str(r#"{"text":"hi","client_nonce":"abc-123"}"#).unwrap();
        assert_eq!(send_nonce.client_nonce.as_deref(), Some("abc-123"));

        let target_id = Uuid::new_v4();
        let fwd_req: ForwardRequest =
            serde_json::from_value(json!({ "target_chat_id": target_id })).unwrap();
        assert_eq!(fwd_req.target_chat_id, target_id);
        assert!(fwd_req.client_nonce.is_none());

        let reveal_default: RevealRequest = serde_json::from_str("{}").unwrap();
        assert!(reveal_default.accept);
        assert_eq!(compute_reveal_status(false, false), "anonymous");
        assert_eq!(compute_reveal_status(true, false), "selfRequested");
        assert_eq!(compute_reveal_status(false, true), "peerRequested");
        assert_eq!(compute_reveal_status(true, true), "mutuallyRevealed");

        let dto = map_conversation_dto(
            ConversationRow {
                id: Uuid::nil(),
                user_low_id: Uuid::from_u128(1),
                user_high_id: Uuid::from_u128(2),
                user_low_revealed: false,
                user_high_revealed: false,
                user_low_muted: false,
                user_high_muted: false,
                user_low_last_read_at: None,
                user_high_last_read_at: None,
                is_expiring: false,
                expires_at: None,
                last_message_at: Utc::now(),
                last_message_preview: None,
                peer_handle: Some("midnight_owl".to_string()),
                peer_emoji: "🌙".to_string(),
                peer_gender: Some("Female".to_string()),
                peer_is_verified: true,
                revealed_real_name: None,
                revealed_roll_no: None,
                unread_count: 0,
            },
            Uuid::from_u128(1),
        );
        assert_eq!(dto.gender_label, "Female");
        assert_eq!(dto.gender_symbol, "♀");
    }
}
