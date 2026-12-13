use axum::{
    extract::{Path, Query, State},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool};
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
    utils::{compute_initials, format_at_handle},
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/connect/deck", get(get_deck))
        .route("/connect/pulse", get(get_pulse))
        .route("/connect/sparks", get(get_sparks))
        .route("/connect/deck/reset", post(reset_deck))
        .route("/connect/deck-presets", get(get_deck_presets))
        .route("/connect/profiles/{profile_id}/pass", post(pass_profile))
        .route("/connect/profiles/{profile_id}/wave", post(wave_profile))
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
    waved_ids: Vec<Uuid>,
}

async fn get_deck(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<DeckQuery>,
) -> AppResult<Json<DeckResponse>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let profiles = fetch_candidate_profiles(&state.db, auth.user_id, &q.filter, limit).await?;
    let waved_ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT target_id FROM connect_waves WHERE sender_id = $1")
            .bind(auth.user_id)
            .fetch_all(&state.db)
            .await?;

    Ok(Json(DeckResponse {
        profiles,
        waved_ids,
    }))
}

async fn fetch_candidate_profiles(
    db: &PgPool,
    caller_id: Uuid,
    filter: &str,
    limit: i64,
) -> AppResult<Vec<ConnectProfileDto>> {
    let caller_is_nitw: bool =
        sqlx::query_scalar("SELECT is_nitw_student FROM users WHERE id = $1")
            .bind(caller_id)
            .fetch_one(db)
            .await?;

    // CRITICAL: Never select or expose whether candidate has already liked caller!
    let rows: Vec<CandidateRow> = sqlx::query_as(
        r#"
        SELECT
            u.id, u.avatar_emoji, u.handle, u.gender,
            u.is_nitw_student, u.lead_prompt_label, u.lead_prompt_answer,
            u.bio, u.vibe_chips, u.interests, u.active_deck_id
        FROM users u
        WHERE u.id <> $1
          AND u.handle IS NOT NULL
          AND COALESCE(u.show_deck_in_connect, FALSE) = TRUE
          AND COALESCE(TRIM(u.lead_prompt_answer), '') <> ''
          AND u.visibility_mode <> 'matchesOnly'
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

    let mut profiles: Vec<ConnectProfileDto> = rows
        .into_iter()
        .map(map_candidate_to_profile)
        .filter(|p| {
            filter == "verifiedStudents"
                || p.audience_tags.is_empty()
                || p.audience_tags.iter().any(|tag| tag == filter)
        })
        .take(limit as usize)
        .collect();

    if profiles.len() > limit as usize {
        profiles.truncate(limit as usize);
    }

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
    let vibe_chips = c.vibe_chips.unwrap_or_default();
    let interests = c.interests.unwrap_or_default();

    let mut prompts = Vec::new();
    if !lead_prompt_answer.trim().is_empty() {
        prompts.push(ConnectPromptDto {
            label: if lead_prompt_label.trim().is_empty() {
                "Campus ritual".to_string()
            } else {
                lead_prompt_label
            },
            answer: lead_prompt_answer,
            icon: match active_deck_id {
                "coffee-cinema" => "movie",
                "midnight-coders" => "night",
                "indie-acoustic" => "music",
                "trail-runners" => "explore",
                _ => "cafe",
            },
            tone: "blue",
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

    let mut sparks: Vec<SparkDto> = match_rows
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

    // Include incoming waves from users not yet matched/hidden/reported
    let wave_rows: Vec<(Uuid, Option<String>, String)> = sqlx::query_as(
        r#"
        SELECT u.id, u.handle, u.avatar_emoji
        FROM connect_waves cw
        JOIN users u ON u.id = cw.sender_id
        WHERE cw.target_id = $1
          AND NOT EXISTS (
              SELECT 1 FROM conversations c
              WHERE c.user_low_id = LEAST($1, u.id) AND c.user_high_id = GREATEST($1, u.id)
          )
          AND NOT EXISTS (
              SELECT 1 FROM moderation_reports mr
              WHERE mr.target_type = 'user' AND mr.reporter_id = $1 AND mr.target_id = u.id
          )
        ORDER BY cw.created_at DESC
        LIMIT 6
        "#,
    )
    .bind(auth.user_id)
    .fetch_all(&state.db)
    .await?;

    for (uid, handle, emoji) in wave_rows {
        let h = format_at_handle(handle.as_deref());
        let initials = compute_initials(&h);
        sparks.push(SparkDto {
            profile_id: uid,
            handle: h,
            initials,
            emoji,
            ring_colors: ["#F59E0B", "#EC4899"],
            conversation_id: None,
        });
    }

    Ok(Json(SparksResponse { sparks }))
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
struct WaveResponse {
    waved: bool,
}

async fn wave_profile(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(profile_id): Path<Uuid>,
) -> AppResult<Json<WaveResponse>> {
    ensure_target_exists(&state.db, auth.user_id, profile_id).await?;
    sqlx::query(
        "INSERT INTO connect_waves (sender_id, target_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(auth.user_id)
    .bind(profile_id)
    .execute(&state.db)
    .await?;

    let sender_handle: Option<String> = sqlx::query_scalar("SELECT handle FROM users WHERE id = $1")
        .bind(auth.user_id)
        .fetch_optional(&state.db)
        .await?
        .flatten();

    let _ = enqueue_fcm_push(
        &state.db,
        &state.notif_notify,
        FcmPushRequest {
            recipient_user_id: profile_id,
            category: "connect_wave".to_string(),
            channel_id: "matches".to_string(),
            title: "Someone waved at you!".to_string(),
            body: format!(
                "{} sent you a wave on Campus Connect.",
                format_at_handle(sender_handle.as_deref())
            ),
            route: "/connect".to_string(),
            entity_id: Some(auth.user_id.to_string()),
            chat_id: None,
            run_at: None,
        },
    )
    .await;

    Ok(Json(WaveResponse { waved: true }))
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

    let (low, high) = if auth.user_id < profile_id {
        (auth.user_id, profile_id)
    } else {
        (profile_id, auth.user_id)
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
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;

    let caller_conv = fetch_conversation_dto(&state.db, auth.user_id, conv_id).await?;
    let peer_conv = fetch_conversation_dto(&state.db, profile_id, conv_id).await?;

    state.ws_hub.send_to_user(
        profile_id,
        ServerEvent::new("connect.match.created", json!({ "conversation": peer_conv })),
    );
    state.ws_hub.send_to_user(
        auth.user_id,
        ServerEvent::new("connect.match.created", json!({ "conversation": caller_conv })),
    );

    let _ = enqueue_fcm_push(
        &state.db,
        &state.notif_notify,
        FcmPushRequest {
            recipient_user_id: profile_id,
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

    Ok(Json(LikeResponse {
        is_mutual_match: true,
        conversation: Some(caller_conv),
    }))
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
    sqlx::query(
        "DELETE FROM connect_swipes WHERE swiper_id = $1 AND action = 'pass'",
    )
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;

    let profiles =
        fetch_candidate_profiles(&state.db, auth.user_id, "verifiedStudents", 20).await?;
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
