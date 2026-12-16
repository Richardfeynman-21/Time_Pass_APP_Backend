use axum::{
    extract::{Path, Query, State},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    modules::{
        chats::{fetch_conversation_dto, ChatConversationDto},
        notifications::{enqueue_admin_alert, enqueue_fcm_push, FcmPushRequest},
    },
    pagination::clamp_limit,
    realtime::events::ServerEvent,
    state::AppState,
    utils::{compute_initials, format_at_handle, format_time_ago},
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/connect/deck", get(get_deck))
        .route("/connect/pulse", get(get_pulse))
        .route("/connect/sparks", get(get_sparks))
        .route("/connect/requests", get(get_requests))
        .route("/connect/requests/{request_id}/accept", post(accept_request))
        .route("/connect/requests/{request_id}/decline", post(decline_request))
        .route("/connect/deck/reset", post(reset_deck))
        .route("/connect/deck-presets", get(get_deck_presets))
        .route("/connect/profiles/{profile_id}/pass", post(pass_profile))
        .route("/connect/profiles/{profile_id}/like", post(like_profile))
        .route("/connect/profiles/{profile_id}/hide", post(hide_profile))
        .route("/connect/profiles/{profile_id}/report", post(report_profile))
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectPromptDto {
    pub label: String,
    pub answer: String,
    pub icon: &'static str,
    pub tone: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectProfileDto {
    pub id: Uuid,
    pub emoji: String,
    pub handle: String,
    pub gender_symbol: &'static str,
    pub gender_label: String,
    pub verification_label: String,
    pub prompts: Vec<ConnectPromptDto>,
    pub vibe_tags: Vec<String>,
    pub audience_tags: Vec<String>,
}

#[derive(Debug, FromRow)]
struct CandidateRow {
    id: Uuid,
    avatar_emoji: String,
    handle: Option<String>,
    gender: Option<String>,
    is_nitw_student: bool,
    lead_prompt_label: Option<String>,
    lead_prompt_answer: Option<String>,
    second_prompt_label: Option<String>,
    second_prompt_answer: Option<String>,
    bio: String,
    vibe_chips: Option<Vec<String>>,
    interests: Option<Vec<String>>,
    active_deck_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct DeckQuery {
    #[serde(default = "default_verified_students")]
    filter: String,
    limit: Option<i64>,
}

fn default_verified_students() -> String {
    "verifiedStudents".to_string()
}

#[derive(Debug, Serialize)]
struct DeckResponse {
    profiles: Vec<ConnectProfileDto>,
}

async fn get_deck(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<DeckQuery>,
) -> AppResult<Json<DeckResponse>> {
    let caller_is_nitw = fetch_caller_connect_flags(
        &state.db,
        auth.user_id,
        "Create your Match Deck before viewing other profiles.",
    )
    .await?;
    let limit = clamp_limit(q.limit, 20, 50);
    let profiles =
        fetch_candidate_profiles(&state.db, auth.user_id, caller_is_nitw, &q.filter, limit)
            .await?;

    Ok(Json(DeckResponse { profiles }))
}

async fn fetch_caller_connect_flags(
    db: &PgPool,
    caller_id: Uuid,
    deck_required_msg: &str,
) -> AppResult<bool> {
    let (caller_is_nitw, has_deck): (bool, bool) = sqlx::query_as(
        r#"
        SELECT
            is_nitw_student,
            (
                COALESCE(TRIM(active_deck_id), '') <> ''
                OR COALESCE(TRIM(lead_prompt_answer), '') <> ''
                OR COALESCE(array_length(vibe_chips, 1), 0) > 0
            )
        FROM users
        WHERE id = $1
        "#,
    )
    .bind(caller_id)
    .fetch_one(db)
    .await?;

    if !has_deck {
        return Err(AppError::DeckRequired(deck_required_msg.to_string()));
    }
    Ok(caller_is_nitw)
}

async fn fetch_candidate_profiles(
    db: &PgPool,
    caller_id: Uuid,
    caller_is_nitw: bool,
    filter: &str,
    limit: i64,
) -> AppResult<Vec<ConnectProfileDto>> {

    // CRITICAL: Never select or expose whether candidate has already liked caller!
    let rows: Vec<CandidateRow> = sqlx::query_as(
        r#"
        SELECT
            u.id, u.avatar_emoji, u.handle, u.gender,
            u.is_nitw_student, u.lead_prompt_label, u.lead_prompt_answer,
            u.second_prompt_label, u.second_prompt_answer,
            u.bio, u.vibe_chips, u.interests, u.active_deck_id
        FROM users u
        WHERE u.id <> $1
          AND u.handle IS NOT NULL
          AND COALESCE(u.show_deck_in_connect, FALSE) = TRUE
          AND COALESCE(TRIM(u.lead_prompt_answer), '') <> ''
          AND u.visibility_mode <> 'matchesOnly'
          AND NOT (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW()))
          AND NOT EXISTS (
              SELECT 1 FROM blocked_emails be
              WHERE LOWER(be.email) = LOWER(u.email)
          )
          AND $2 = TRUE
          AND NOT EXISTS (
              SELECT 1 FROM connect_swipes cs
              WHERE cs.swiper_id = $1 AND cs.target_id = u.id
          )
          AND NOT EXISTS (
              SELECT 1 FROM moderation_reports mr
              WHERE mr.target_type = 'user' AND mr.reporter_id = $1 AND mr.target_id = u.id
          )
          AND NOT EXISTS (
              SELECT 1 FROM conversations c
              WHERE (c.user_low_id = LEAST($1, u.id) AND c.user_high_id = GREATEST($1, u.id))
          )
        ORDER BY u.last_active_at DESC, u.created_at DESC
        LIMIT $3
        "#,
    )
    .bind(caller_id)
    .bind(caller_is_nitw)
    .bind(limit * 3)
    .fetch_all(db)
    .await?;

    let profiles: Vec<ConnectProfileDto> = rows
        .into_iter()
        .map(map_candidate_to_profile)
        .filter(|p| {
            filter == "verifiedStudents"
                || p.audience_tags.is_empty()
                || p.audience_tags.iter().any(|tag| tag == filter)
        })
        .take(limit as usize)
        .collect();

    Ok(profiles)
}

fn map_candidate_to_profile(c: CandidateRow) -> ConnectProfileDto {
    let gender_label = c
        .gender
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| "Student".to_string());

    let gender_symbol = match gender_label.to_lowercase().as_str() {
        "female" => "♀",
        "male" => "♂",
        _ => "⚧",
    };

    let verification_label = if c.is_nitw_student {
        "Verified Student".to_string()
    } else {
        "Campus Verified".to_string()
    };

    let active_deck_id = c.active_deck_id.as_deref().unwrap_or("");
    let lead_prompt_label = c.lead_prompt_label.unwrap_or_default();
    let lead_prompt_answer = c.lead_prompt_answer.unwrap_or_default();
    let second_prompt_label = c.second_prompt_label.unwrap_or_default();
    let second_prompt_answer = c.second_prompt_answer.unwrap_or_default();
    let vibe_chips = c.vibe_chips.unwrap_or_default();
    let interests = c.interests.unwrap_or_default();
    let deck_icon = match active_deck_id {
        "coffee-cinema" => "movie",
        "midnight-coders" => "night",
        "indie-acoustic" => "music",
        "trail-runners" => "explore",
        _ => "cafe",
    };

    let mut prompts = Vec::new();
    if !lead_prompt_answer.trim().is_empty() {
        prompts.push(ConnectPromptDto {
            label: if lead_prompt_label.trim().is_empty() {
                "Campus ritual".to_string()
            } else {
                lead_prompt_label
            },
            answer: lead_prompt_answer,
            icon: deck_icon,
            tone: "blue",
        });
    }
    if !second_prompt_answer.trim().is_empty() {
        prompts.push(ConnectPromptDto {
            label: if second_prompt_label.trim().is_empty() {
                "More about me".to_string()
            } else {
                second_prompt_label
            },
            answer: second_prompt_answer,
            icon: deck_icon,
            tone: "orange",
        });
    }
    if !c.bio.trim().is_empty() {
        prompts.push(ConnectPromptDto {
            label: "About me".to_string(),
            answer: c.bio,
            icon: "cafe",
            tone: "orange",
        });
    }

    let mut audience_tags = vec!["verifiedStudents".to_string()];
    let combined_lower: Vec<String> = vibe_chips
        .iter()
        .chain(interests.iter())
        .map(|s| s.to_lowercase())
        .collect();

    if active_deck_id == "midnight-coders"
        || combined_lower
            .iter()
            .any(|t| t.contains("night") || t.contains("midnight") || t.contains("lo-fi"))
    {
        audience_tags.push("nightOwls".to_string());
    }
    if active_deck_id == "coffee-cinema"
        || active_deck_id == "indie-acoustic"
        || combined_lower
            .iter()
            .any(|t| t.contains("cinema") || t.contains("movie") || t.contains("music") || t.contains("indie"))
    {
        audience_tags.push("movieAndMusic".to_string());
    }
    if active_deck_id == "trail-runners"
        || combined_lower
            .iter()
            .any(|t| t.contains("stem") || t.contains("cycl") || t.contains("badminton") || t.contains("star") || t.contains("builder"))
    {
        audience_tags.push("stemAndOutdoors".to_string());
    }

    let mut vibe_tags = vibe_chips;
    for interest in interests {
        if vibe_tags.len() >= 6 {
            break;
        }
        if !vibe_tags.contains(&interest) {
            vibe_tags.push(interest);
        }
    }

    ConnectProfileDto {
        id: c.id,
        emoji: c.avatar_emoji,
        handle: format_at_handle(c.handle.as_deref()),
        gender_symbol,
        gender_label,
        verification_label,
        prompts,
        vibe_tags,
        audience_tags,
    }
}

#[derive(Debug, Serialize)]
struct PulseResponse {
    matches_tonight: i64,
    active_users_now: i64,
}

async fn get_pulse(_auth: AuthUser, State(state): State<AppState>) -> AppResult<Json<PulseResponse>> {
    let matches_tonight: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversations WHERE created_at > NOW() - INTERVAL '24 hours'",
    )
    .fetch_one(&state.db)
    .await?;

    let active_users_now = state.ws_hub.active_users_count();

    Ok(Json(PulseResponse {
        matches_tonight,
        active_users_now,
    }))
}

#[derive(Debug, Serialize)]
struct SparkDto {
    profile_id: Uuid,
    handle: String,
    initials: String,
    emoji: String,
    ring_colors: [&'static str; 2],
    conversation_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
struct SparksResponse {
    sparks: Vec<SparkDto>,
}

#[derive(Debug, FromRow)]
struct SparkConvRow {
    conv_id: Uuid,
    peer_id: Uuid,
    peer_handle: Option<String>,
    peer_emoji: String,
}

async fn get_sparks(auth: AuthUser, State(state): State<AppState>) -> AppResult<Json<SparksResponse>> {
    let match_rows: Vec<SparkConvRow> = sqlx::query_as(
        r#"
        SELECT
            c.id AS conv_id,
            CASE WHEN c.user_low_id = $1 THEN c.user_high_id ELSE c.user_low_id END AS peer_id,
            u.handle AS peer_handle,
            u.avatar_emoji AS peer_emoji
        FROM conversations c
        JOIN users u ON u.id = CASE WHEN c.user_low_id = $1 THEN c.user_high_id ELSE c.user_low_id END
        WHERE (c.user_low_id = $1 AND NOT c.user_low_deleted)
           OR (c.user_high_id = $1 AND NOT c.user_high_deleted)
        ORDER BY c.last_message_at DESC
        LIMIT 10
        "#,
    )
    .bind(auth.user_id)
    .fetch_all(&state.db)
    .await?;

    let sparks: Vec<SparkDto> = match_rows
        .into_iter()
        .map(|r| {
            let h = format_at_handle(r.peer_handle.as_deref());
            let initials = compute_initials(&h);
            SparkDto {
                profile_id: r.peer_id,
                handle: h,
                initials,
                emoji: r.peer_emoji,
                ring_colors: ["#10B981", "#3B82F6"],
                conversation_id: Some(r.conv_id),
            }
        })
        .collect();

    Ok(Json(SparksResponse { sparks }))
}

#[derive(Debug, FromRow)]
struct RequestRow {
    id: Uuid,
    avatar_emoji: String,
    handle: Option<String>,
    gender: Option<String>,
    is_nitw_student: bool,
    lead_prompt_label: Option<String>,
    lead_prompt_answer: Option<String>,
    second_prompt_label: Option<String>,
    second_prompt_answer: Option<String>,
    bio: String,
    vibe_chips: Option<Vec<String>>,
    interests: Option<Vec<String>>,
    active_deck_id: Option<String>,
    requested_at: DateTime<Utc>,
}

impl From<RequestRow> for CandidateRow {
    fn from(r: RequestRow) -> Self {
        Self {
            id: r.id,
            avatar_emoji: r.avatar_emoji,
            handle: r.handle,
            gender: r.gender,
            is_nitw_student: r.is_nitw_student,
            lead_prompt_label: r.lead_prompt_label,
            lead_prompt_answer: r.lead_prompt_answer,
            second_prompt_label: r.second_prompt_label,
            second_prompt_answer: r.second_prompt_answer,
            bio: r.bio,
            vibe_chips: r.vibe_chips,
            interests: r.interests,
            active_deck_id: r.active_deck_id,
        }
    }
}

#[derive(Debug, Serialize)]
struct ConnectRequestDto {
    id: Uuid,
    profile: ConnectProfileDto,
    requested_at_label: String,
}

#[derive(Debug, Serialize)]
struct RequestsResponse {
    requests: Vec<ConnectRequestDto>,
}

async fn get_requests(
    auth: AuthUser,
    State(state): State<AppState>,
) -> AppResult<Json<RequestsResponse>> {
    ensure_caller_has_deck(
        &state.db,
        auth.user_id,
        "Create your Match Deck before viewing Connect requests.",
    )
    .await?;

    let rows: Vec<RequestRow> = sqlx::query_as(
        r#"
        SELECT
            u.id, u.avatar_emoji, u.handle, u.gender,
            u.is_nitw_student, u.lead_prompt_label, u.lead_prompt_answer,
            u.second_prompt_label, u.second_prompt_answer,
            u.bio, u.vibe_chips, u.interests, u.active_deck_id,
            cs.created_at AS requested_at
        FROM connect_swipes cs
        JOIN users u ON u.id = cs.swiper_id
        WHERE cs.target_id = $1
          AND cs.action = 'like'
          AND u.handle IS NOT NULL
          AND NOT (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW()))
          AND NOT EXISTS (
              SELECT 1 FROM blocked_emails be
              WHERE LOWER(be.email) = LOWER(u.email)
          )
          AND NOT EXISTS (
              SELECT 1 FROM connect_swipes cs_self
              WHERE cs_self.swiper_id = $1
                AND cs_self.target_id = u.id
                AND cs_self.action IN ('like', 'hide', 'decline')
          )
          AND NOT EXISTS (
              SELECT 1 FROM moderation_reports mr
              WHERE mr.target_type = 'user' AND mr.reporter_id = $1 AND mr.target_id = u.id
          )
          AND NOT EXISTS (
              SELECT 1 FROM conversations c
              WHERE c.user_low_id = LEAST($1, u.id) AND c.user_high_id = GREATEST($1, u.id)
          )
        ORDER BY cs.created_at DESC, u.id DESC
        LIMIT 50
        "#,
    )
    .bind(auth.user_id)
    .fetch_all(&state.db)
    .await?;

    let requests = rows
        .into_iter()
        .map(|row| {
            let requested_at_label = format_time_ago(row.requested_at);
            let id = row.id;
            let profile = map_candidate_to_profile(row.into());
            ConnectRequestDto {
                id,
                profile,
                requested_at_label,
            }
        })
        .collect();

    Ok(Json(RequestsResponse { requests }))
}

async fn accept_request(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(request_id): Path<Uuid>,
) -> AppResult<Json<LikeResponse>> {
    if auth.user_id == request_id {
        return Err(AppError::validation("Cannot target your own profile."));
    }
    ensure_caller_has_deck(
        &state.db,
        auth.user_id,
        "Create your Match Deck before accepting Connect requests.",
    )
    .await?;

    let mut tx = state.db.begin().await?;
    ensure_pending_connect_request(&mut tx, auth.user_id, request_id).await?;

    sqlx::query(
        r#"
        INSERT INTO connect_swipes (swiper_id, target_id, action)
        VALUES ($1, $2, 'like')
        ON CONFLICT (swiper_id, target_id) DO UPDATE SET action = 'like', created_at = NOW()
        "#,
    )
    .bind(auth.user_id)
    .bind(request_id)
    .execute(&mut *tx)
    .await?;

    let conv_id = create_match_conversation(&mut tx, auth.user_id, request_id).await?;
    tx.commit().await?;

    let caller_conv = notify_mutual_match(&state, auth.user_id, request_id, conv_id).await?;
    Ok(Json(LikeResponse {
        is_mutual_match: true,
        conversation: Some(caller_conv),
    }))
}

async fn decline_request(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(request_id): Path<Uuid>,
) -> AppResult<Json<OkResponse>> {
    if auth.user_id == request_id {
        return Err(AppError::validation("Cannot target your own profile."));
    }
    ensure_caller_has_deck(
        &state.db,
        auth.user_id,
        "Create your Match Deck before declining Connect requests.",
    )
    .await?;

    let mut tx = state.db.begin().await?;
    ensure_pending_connect_request(&mut tx, auth.user_id, request_id).await?;

    sqlx::query(
        r#"
        INSERT INTO connect_swipes (swiper_id, target_id, action)
        VALUES ($1, $2, 'decline')
        ON CONFLICT (swiper_id, target_id) DO UPDATE SET action = 'decline', created_at = NOW()
        "#,
    )
    .bind(auth.user_id)
    .bind(request_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(Json(OkResponse { ok: true }))
}

async fn ensure_pending_connect_request(
    tx: &mut Transaction<'_, Postgres>,
    caller_id: Uuid,
    requester_id: Uuid,
) -> AppResult<()> {
    let pending: bool = sqlx::query_scalar(
        r#"
        SELECT EXISTS(
            SELECT 1
            FROM connect_swipes cs
            JOIN users u ON u.id = cs.swiper_id
            WHERE cs.swiper_id = $2
              AND cs.target_id = $1
              AND cs.action = 'like'
              AND u.handle IS NOT NULL
              AND NOT (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW()))
              AND NOT EXISTS (
                  SELECT 1 FROM blocked_emails be
                  WHERE LOWER(be.email) = LOWER(u.email)
              )
              AND NOT EXISTS (
                  SELECT 1 FROM connect_swipes cs_self
                  WHERE cs_self.swiper_id = $1
                    AND cs_self.target_id = $2
                    AND cs_self.action IN ('like', 'hide', 'decline')
              )
              AND NOT EXISTS (
                  SELECT 1 FROM moderation_reports mr
                  WHERE mr.target_type = 'user' AND mr.reporter_id = $1 AND mr.target_id = $2
              )
              AND NOT EXISTS (
                  SELECT 1 FROM conversations c
                  WHERE c.user_low_id = LEAST($1, $2) AND c.user_high_id = GREATEST($1, $2)
              )
        )
        "#,
    )
    .bind(caller_id)
    .bind(requester_id)
    .fetch_one(&mut **tx)
    .await?;

    if !pending {
        return Err(AppError::NotFound("Connect request not found.".to_string()));
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct OkResponse {
    ok: bool,
}

async fn pass_profile(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(profile_id): Path<Uuid>,
) -> AppResult<Json<OkResponse>> {
    ensure_target_exists(&state.db, auth.user_id, profile_id).await?;
    sqlx::query(
        r#"
        INSERT INTO connect_swipes (swiper_id, target_id, action)
        VALUES ($1, $2, 'pass')
        ON CONFLICT (swiper_id, target_id) DO UPDATE SET action = 'pass', created_at = NOW()
        "#,
    )
    .bind(auth.user_id)
    .bind(profile_id)
    .execute(&state.db)
    .await?;

    Ok(Json(OkResponse { ok: true }))
}

#[derive(Debug, Serialize)]
struct LikeResponse {
    is_mutual_match: bool,
    conversation: Option<ChatConversationDto>,
}

async fn like_profile(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(profile_id): Path<Uuid>,
) -> AppResult<Json<LikeResponse>> {
    ensure_target_exists(&state.db, auth.user_id, profile_id).await?;

    let mut tx = state.db.begin().await?;

    sqlx::query(
        r#"
        INSERT INTO connect_swipes (swiper_id, target_id, action)
        VALUES ($1, $2, 'like')
        ON CONFLICT (swiper_id, target_id) DO UPDATE SET action = 'like', created_at = NOW()
        "#,
    )
    .bind(auth.user_id)
    .bind(profile_id)
    .execute(&mut *tx)
    .await?;

    let reciprocal: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM connect_swipes WHERE swiper_id = $1 AND target_id = $2 AND action = 'like')",
    )
    .bind(profile_id)
    .bind(auth.user_id)
    .fetch_one(&mut *tx)
    .await?;

    if !reciprocal {
        tx.commit().await?;
        return Ok(Json(LikeResponse {
            is_mutual_match: false,
            conversation: None,
        }));
    }

    let conv_id = create_match_conversation(&mut tx, auth.user_id, profile_id).await?;
    tx.commit().await?;

    let caller_conv = notify_mutual_match(&state, auth.user_id, profile_id, conv_id).await?;

    Ok(Json(LikeResponse {
        is_mutual_match: true,
        conversation: Some(caller_conv),
    }))
}

async fn create_match_conversation(
    tx: &mut Transaction<'_, Postgres>,
    user_a: Uuid,
    user_b: Uuid,
) -> AppResult<Uuid> {
    let (low, high) = if user_a < user_b {
        (user_a, user_b)
    } else {
        (user_b, user_a)
    };

    let conv_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO conversations (user_low_id, user_high_id, last_message_preview)
        VALUES ($1, $2, 'You matched on Campus Connect!')
        ON CONFLICT (user_low_id, user_high_id) DO UPDATE SET
            user_low_deleted = FALSE,
            user_high_deleted = FALSE,
            last_message_at = NOW()
        RETURNING id
        "#,
    )
    .bind(low)
    .bind(high)
    .fetch_one(&mut **tx)
    .await?;

    Ok(conv_id)
}

async fn notify_mutual_match(
    state: &AppState,
    caller_id: Uuid,
    peer_id: Uuid,
    conv_id: Uuid,
) -> AppResult<ChatConversationDto> {
    let (caller_conv, peer_conv) = tokio::try_join!(
        fetch_conversation_dto(&state.db, caller_id, conv_id),
        fetch_conversation_dto(&state.db, peer_id, conv_id),
    )?;

    state.ws_hub.send_to_user(
        peer_id,
        ServerEvent::new("connect.match.created", json!({ "conversation": peer_conv })),
    );
    state.ws_hub.send_to_user(
        caller_id,
        ServerEvent::new("connect.match.created", json!({ "conversation": caller_conv })),
    );

    let _ = enqueue_fcm_push(
        &state.db,
        &state.notif_notify,
        FcmPushRequest {
            recipient_user_id: peer_id,
            category: "mutual_match".to_string(),
            channel_id: "matches".to_string(),
            title: "It's a Mutual Match!".to_string(),
            body: format!("You and {} sparked on Campus Connect.", peer_conv.handle),
            route: format!("/messages/{conv_id}"),
            entity_id: Some(conv_id.to_string()),
            chat_id: Some(conv_id.to_string()),
            run_at: None,
        },
    )
    .await;

    Ok(caller_conv)
}

#[derive(Debug, Serialize)]
struct HideResponse {
    hidden: bool,
}

async fn hide_profile(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(profile_id): Path<Uuid>,
) -> AppResult<Json<HideResponse>> {
    ensure_target_exists(&state.db, auth.user_id, profile_id).await?;
    sqlx::query(
        r#"
        INSERT INTO connect_swipes (swiper_id, target_id, action)
        VALUES ($1, $2, 'hide')
        ON CONFLICT (swiper_id, target_id) DO UPDATE SET action = 'hide', created_at = NOW()
        "#,
    )
    .bind(auth.user_id)
    .bind(profile_id)
    .execute(&state.db)
    .await?;
    Ok(Json(HideResponse { hidden: true }))
}

#[derive(Debug, Deserialize)]
struct ReportProfileRequest {
    reason: String,
}

#[derive(Debug, Serialize)]
struct ReportResponse {
    reported: bool,
}

async fn report_profile(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(profile_id): Path<Uuid>,
    Json(req): Json<ReportProfileRequest>,
) -> AppResult<Json<ReportResponse>> {
    ensure_target_exists(&state.db, auth.user_id, profile_id).await?;
    let reason = req.reason.trim();
    if reason.is_empty() {
        return Err(AppError::validation_field("reason", "Reason is required."));
    }

    sqlx::query(
        r#"
        INSERT INTO moderation_reports (target_type, target_id, reporter_id, reason)
        VALUES ('user', $2, $1, $3)
        ON CONFLICT (target_type, target_id, reporter_id) WHERE target_type IN ('post', 'user')
        DO UPDATE SET reason = EXCLUDED.reason
        "#,
    )
    .bind(auth.user_id)
    .bind(profile_id)
    .bind(reason)
    .execute(&state.db)
    .await?;

    let is_urgent = reason.eq_ignore_ascii_case("doxxing") || reason.eq_ignore_ascii_case("harassment");
    let prefix = if is_urgent { "[URGENT]" } else { "[Alert]" };

    enqueue_admin_alert(
        &state.db,
        &state.config,
        &state.notif_notify,
        "connect_report",
        Some(&format!("connect_report:{profile_id}")),
        &format!("{prefix} Connect Profile Reported: {profile_id}"),
        &format!(
            "Target User: {profile_id}\nReporter: {}\nReason: {reason}",
            auth.user_id
        ),
        json!({
            "target_user_id": profile_id,
            "reporter_id": auth.user_id,
            "reason": reason,
        }),
    )
    .await?;

    Ok(Json(ReportResponse { reported: true }))
}

#[derive(Debug, Serialize)]
struct ResetDeckResponse {
    profiles: Vec<ConnectProfileDto>,
}

async fn reset_deck(
    auth: AuthUser,
    State(state): State<AppState>,
) -> AppResult<Json<ResetDeckResponse>> {
    let caller_is_nitw = fetch_caller_connect_flags(
        &state.db,
        auth.user_id,
        "Create your Match Deck before viewing other profiles.",
    )
    .await?;

    sqlx::query(
        "DELETE FROM connect_swipes WHERE swiper_id = $1 AND action = 'pass'",
    )
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;

    let profiles = fetch_candidate_profiles(
        &state.db,
        auth.user_id,
        caller_is_nitw,
        "verifiedStudents",
        20,
    )
    .await?;
    Ok(Json(ResetDeckResponse { profiles }))
}

#[derive(Debug, Serialize)]
struct DeckPresetDto {
    id: &'static str,
    emoji: &'static str,
    title: &'static str,
    badge_label: &'static str,
    prompt_label: &'static str,
    prompt_answer: &'static str,
    chips: &'static [&'static str],
}

#[derive(Debug, Serialize)]
struct DeckPresetsResponse {
    presets: Vec<DeckPresetDto>,
    prompt_options: Vec<&'static str>,
    vibe_pool: Vec<&'static str>,
    interest_pool: Vec<&'static str>,
}

async fn get_deck_presets(_auth: AuthUser) -> AppResult<Json<DeckPresetsResponse>> {
    let presets = vec![
        DeckPresetDto {
            id: "coffee-cinema",
            emoji: "☕",
            title: "Coffee & Cinema",
            badge_label: "Creative",
            prompt_label: "Ideal weekend on campus",
            prompt_answer: "Filter coffee at FC, an indie film screening at Ambedkar Audi, and late-night chai walks.",
            chips: &["Cinema Buff", "Filter Coffee", "Night Owl"],
        },
        DeckPresetDto {
            id: "midnight-coders",
            emoji: "🌙",
            title: "Midnight Library",
            badge_label: "Tech & Chill",
            prompt_label: "Where you will find me at 1 AM",
            prompt_answer: "Third floor central library corner with lo-fi beats and iced americano.",
            chips: &["Night Owl", "Builder", "Lo-Fi"],
        },
        DeckPresetDto {
            id: "indie-acoustic",
            emoji: "🎧",
            title: "Indie & Vinyl",
            badge_label: "Music",
            prompt_label: "Song currently on repeat",
            prompt_answer: "Tiny Desk sessions, Prateek Kuhad, and acoustic jams on the hostel terrace.",
            chips: &["Indie Music", "Stargazing", "Acoustic"],
        },
        DeckPresetDto {
            id: "trail-runners",
            emoji: "🌿",
            title: "Campus & Trails",
            badge_label: "Outdoors",
            prompt_label: "Best reset after exams",
            prompt_answer: "Early morning cycling loop past Kazipet and sunset badminton at SAC.",
            chips: &["Badminton", "Cycling", "Early Bird"],
        },
    ];

    Ok(Json(DeckPresetsResponse {
        presets,
        prompt_options: vec![
            "Late night campus ritual",
            "Ideal weekend on campus",
            "Where you will find me at 1 AM",
            "Song currently on repeat",
            "Unpopular NITW food opinion",
            "Best reset after exams",
        ],
        vibe_pool: vec![
            "Night Owl",
            "Filter Coffee",
            "Cinema Buff",
            "Indie Music",
            "Builder",
            "Lo-Fi",
            "Stargazing",
            "Badminton",
            "Cycling",
            "Early Bird",
            "Acoustic",
            "Photography",
        ],
        interest_pool: vec![
            "Cinema",
            "Coffee",
            "Indie Music",
            "Startups",
            "AI & Systems",
            "Photography",
            "Badminton",
            "Cricket",
            "Cycling",
            "Books",
            "Gaming",
            "Design",
            "Anime",
            "Stand-up Comedy",
        ],
    }))
}

async fn ensure_caller_has_deck(
    db: &PgPool,
    caller_id: Uuid,
    message: &str,
) -> AppResult<()> {
    fetch_caller_connect_flags(db, caller_id, message).await?;
    Ok(())
}

async fn ensure_target_exists(db: &PgPool, caller_id: Uuid, target_id: Uuid) -> AppResult<()> {
    if caller_id == target_id {
        return Err(AppError::validation("Cannot target your own profile."));
    }
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)")
        .bind(target_id)
        .fetch_one(db)
        .await?;
    if !exists {
        return Err(AppError::NotFound("Profile not found.".to_string()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;

    #[test]
    fn connect_request_dto_json_shape_matches_frontend_contract() {
        let profile = map_candidate_to_profile(CandidateRow {
            id: Uuid::nil(),
            avatar_emoji: "🌙".to_string(),
            handle: Some("midnight_owl".to_string()),
            gender: Some("Female".to_string()),
            is_nitw_student: true,
            lead_prompt_label: Some("Where you will find me at 1 AM".to_string()),
            lead_prompt_answer: Some("Library 3rd floor".to_string()),
            second_prompt_label: Some("Ideal weekend on campus".to_string()),
            second_prompt_answer: Some("Filter coffee at FC".to_string()),
            bio: "Building Rust APIs".to_string(),
            vibe_chips: Some(vec!["Night Owl".to_string()]),
            interests: Some(vec!["Cinema".to_string()]),
            active_deck_id: Some("midnight-coders".to_string()),
        });

        assert_eq!(profile.prompts.len(), 3);
        assert_eq!(profile.prompts[1].label, "Ideal weekend on campus");
        assert_eq!(profile.prompts[1].answer, "Filter coffee at FC");

        let resp = RequestsResponse {
            requests: vec![ConnectRequestDto {
                id: profile.id,
                profile,
                requested_at_label: "5m ago".to_string(),
            }],
        };

        let val = serde_json::to_value(&resp).unwrap();
        assert_eq!(val["requests"][0]["id"], Uuid::nil().to_string());
        assert_eq!(val["requests"][0]["requested_at_label"], "5m ago");
        assert_eq!(val["requests"][0]["profile"]["handle"], "@midnight_owl");
        assert_eq!(
            val["requests"][0]["profile"]["verification_label"],
            "Verified Student"
        );
    }

    #[test]
    fn deck_required_error_maps_to_403_deck_required_code() {
        let resp = AppError::DeckRequired("Create your Match Deck first.".to_string())
            .into_response();
        assert_eq!(resp.status(), axum::http::StatusCode::FORBIDDEN);
    }
}
