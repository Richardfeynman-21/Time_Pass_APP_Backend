pub mod models;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::{get, patch, post, put},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::FromRow;
use uuid::Uuid;

use crate::{
    cache::AuthorPatch,
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    modules::{
        auth::evaluate_handle_availability,
        notifications::enqueue_admin_alert,
        profile::models::{fetch_user_profile, UserProfileResponse},
    },
    state::AppState,
    utils::{format_time_ago, normalize_handle_input},
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/users/me", get(get_my_profile).patch(patch_my_profile).delete(delete_my_account))
        .route("/users/me/activity", get(get_my_activity))
        .route("/users/me/handle", patch(patch_my_handle))
        .route("/users/me/deck", put(put_my_deck))
        .route("/users/me/about", patch(patch_my_about))
        .route("/users/me/privacy", patch(patch_my_privacy))
        .route("/users/me/notifications", patch(patch_my_notifications))
        .route("/users/me/devices", post(register_device))
        .route("/support/feedback", post(submit_support_feedback))
}

async fn get_my_profile(
    auth: AuthUser,
    State(state): State<AppState>,
) -> AppResult<Json<UserProfileResponse>> {
    let profile = fetch_user_profile(&state.db, auth.user_id).await?;
    Ok(Json(profile))
}

#[derive(Debug, Deserialize)]
struct MyActivityQuery {
    #[serde(default = "default_activity_filter")]
    filter: String,
}

fn default_activity_filter() -> String {
    "all".to_string()
}

fn normalize_activity_filter(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "post" | "posts" => "posts",
        "confession" | "confessions" => "confessions",
        _ => "all",
    }
}

fn post_category_label(kind: &str, audience: &str) -> String {
    let suffix = match kind {
        "whisperAudio" => "Whisper Tape",
        "movies" => "Movies & Music",
        _ => match audience {
            "hostel_18k" => "1.8K Hostel",
            "friends" => "Friends",
            _ => "Campus Life",
        },
    };
    format!("Post · {suffix}")
}

fn confession_status_label(is_featured: bool, guesses_count: i32) -> String {
    if is_featured {
        "Featured".to_string()
    } else if guesses_count > 0 {
        "Live".to_string()
    } else {
        "No guesses yet".to_string()
    }
}

#[derive(Debug, FromRow)]
struct ActivityRow {
    id: Uuid,
    item_kind: String,
    post_kind: String,
    audience: String,
    title: String,
    body: String,
    image_urls: Vec<String>,
    clues: Vec<String>,
    score: i32,
    replies_count: i32,
    is_featured: bool,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct MyActivityItemDto {
    id: Uuid,
    kind: &'static str,
    category_label: String,
    time_ago: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    image_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    score: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replies_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_thread_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    clues: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guesses_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_confession_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
struct MyActivityResponse {
    items: Vec<MyActivityItemDto>,
    posts_count: i64,
    confessions_count: i64,
}

async fn get_my_activity(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<MyActivityQuery>,
) -> AppResult<Json<MyActivityResponse>> {
    let filter_key = normalize_activity_filter(&q.filter);

    let (counts, rows): ((i64, i64), Vec<ActivityRow>) = tokio::try_join!(
        sqlx::query_as::<_, (i64, i64)>(
            r#"
            SELECT
                (SELECT COUNT(*) FROM posts WHERE author_id = $1 AND NOT is_hidden),
                (SELECT COUNT(*) FROM confessions WHERE author_id = $1 AND NOT is_hidden)
            "#,
        )
        .bind(auth.user_id)
        .fetch_one(&state.db),
        sqlx::query_as::<_, ActivityRow>(
            r#"
            SELECT * FROM (
                SELECT
                    p.id,
                    'post'::text AS item_kind,
                    p.kind AS post_kind,
                    p.audience,
                    p.title,
                    p.body,
                    p.image_urls,
                    '{}'::text[] AS clues,
                    p.score,
                    p.comment_count AS replies_count,
                    FALSE AS is_featured,
                    p.created_at
                FROM posts p
                WHERE p.author_id = $1
                  AND NOT p.is_hidden
                  AND $2 IN ('all', 'posts')

                UNION ALL

                SELECT
                    c.id,
                    'confession'::text AS item_kind,
                    'guessWho'::text AS post_kind,
                    'campus'::text AS audience,
                    COALESCE(c.confession_title, '')::text AS title,
                    c.body,
                    '{}'::text[] AS image_urls,
                    CASE
                        WHEN c.post_without_clues THEN '{}'::text[]
                        WHEN c.custom_clues IS NOT NULL AND COALESCE(array_length(c.custom_clues, 1), 0) > 0 THEN c.custom_clues
                        ELSE (
                            CASE WHEN NULLIF(TRIM(COALESCE(c.first_letter_clue, '')), '') IS NOT NULL
                                 THEN ARRAY['Starts with: ' || TRIM(c.first_letter_clue)] ELSE '{}'::text[] END
                            ||
                            CASE WHEN NULLIF(TRIM(COALESCE(c.branch_clue, '')), '') IS NOT NULL
                                 THEN ARRAY['Branch: ' || TRIM(c.branch_clue)] ELSE '{}'::text[] END
                        )
                    END AS clues,
                    c.score,
                    c.guess_count AS replies_count,
                    c.is_featured,
                    c.created_at
                FROM confessions c
                WHERE c.author_id = $1
                  AND NOT c.is_hidden
                  AND $2 IN ('all', 'confessions')
            ) activity
            ORDER BY activity.created_at DESC, activity.id DESC
            LIMIT 100
            "#,
        )
        .bind(auth.user_id)
        .bind(filter_key)
        .fetch_all(&state.db)
    )?;

    let items = rows
        .into_iter()
        .map(|r| {
            let time_ago = format_time_ago(r.created_at);
            if r.item_kind == "confession" {
                let title = Some(r.title).filter(|t| !t.trim().is_empty());
                MyActivityItemDto {
                    id: r.id,
                    kind: "confession",
                    category_label: "Confession · Guess Who".to_string(),
                    time_ago,
                    title,
                    body: r.body,
                    image_url: None,
                    score: None,
                    replies_count: None,
                    target_thread_id: None,
                    clues: Some(r.clues),
                    guesses_count: Some(r.replies_count),
                    status_label: Some(confession_status_label(r.is_featured, r.replies_count)),
                    target_confession_id: Some(r.id),
                }
            } else {
                MyActivityItemDto {
                    id: r.id,
                    kind: "post",
                    category_label: post_category_label(&r.post_kind, &r.audience),
                    time_ago,
                    title: Some(r.title),
                    body: r.body,
                    image_url: r.image_urls.into_iter().next(),
                    score: Some(r.score),
                    replies_count: Some(r.replies_count),
                    target_thread_id: Some(r.id),
                    clues: None,
                    guesses_count: None,
                    status_label: None,
                    target_confession_id: None,
                }
            }
        })
        .collect();

    Ok(Json(MyActivityResponse {
        items,
        posts_count: counts.0,
        confessions_count: counts.1,
    }))
}

#[derive(Debug, Deserialize)]
struct PatchProfileRequest {
    bio: Option<String>,
    avatar_emoji: Option<String>,
}

async fn patch_my_profile(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<PatchProfileRequest>,
) -> AppResult<Json<UserProfileResponse>> {
    let bio = match req.bio.as_deref().map(str::trim) {
        Some(trimmed) => {
            if trimmed.chars().count() > 120 {
                return Err(AppError::validation_field(
                    "bio",
                    "Bio must be 120 characters or less.",
                ));
            }
            Some(trimmed.to_string())
        }
        None => None,
    };

    let avatar_emoji = match req.avatar_emoji.as_deref().map(str::trim) {
        Some(trimmed) => {
            if trimmed.is_empty() || trimmed.chars().count() > 8 {
                return Err(AppError::validation_field(
                    "avatar_emoji",
                    "Invalid avatar emoji.",
                ));
            }
            Some(trimmed.to_string())
        }
        None => None,
    };

    if bio.is_some() || avatar_emoji.is_some() {
        sqlx::query(
            r#"
            UPDATE users
            SET bio = COALESCE($2, bio),
                avatar_emoji = COALESCE($3, avatar_emoji),
                updated_at = NOW()
            WHERE id = $1
            "#,
        )
        .bind(auth.user_id)
        .bind(bio)
        .bind(&avatar_emoji)
        .execute(&state.db)
        .await?;

        if avatar_emoji.is_some() {
            state.hot_cache.patch_author(
                auth.user_id,
                &AuthorPatch {
                    avatar_emoji,
                    ..Default::default()
                },
            );
        }
    }

    let profile = fetch_user_profile(&state.db, auth.user_id).await?;
    Ok(Json(profile))
}

#[derive(Debug, Deserialize)]
struct PatchHandleRequest {
    handle: String,
}

#[derive(Debug, Serialize)]
struct PatchHandleResponse {
    handle: String,
}

async fn patch_my_handle(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<PatchHandleRequest>,
) -> AppResult<Json<PatchHandleResponse>> {
    let cleaned = normalize_handle_input(&req.handle);
    let avail = evaluate_handle_availability(&state, &cleaned, Some(auth.user_id)).await?;
    match avail {
        "available" => {}
        "taken" => {
            return Err(AppError::HandleTaken {
                message: "That handle is already taken. Choose another.".to_string(),
            })
        }
        "tooShort" => {
            return Err(AppError::validation_field(
                "handle",
                "Handle must be at least 3 characters.",
            ))
        }
        _ => {
            return Err(AppError::validation_field(
                "handle",
                "Use 3–20 letters, numbers, or underscores.",
            ))
        }
    }

    sqlx::query("UPDATE users SET handle = $2, updated_at = NOW() WHERE id = $1")
        .bind(auth.user_id)
        .bind(&cleaned)
        .execute(&state.db)
        .await?;

    state.hot_cache.patch_author(
        auth.user_id,
        &AuthorPatch {
            handle: Some(cleaned.clone()),
            ..Default::default()
        },
    );

    Ok(Json(PatchHandleResponse { handle: cleaned }))
}

#[derive(Debug, Deserialize)]
struct PutDeckRequest {
    active_deck_id: String,
    lead_prompt_label: String,
    lead_prompt_answer: String,
    #[serde(default)]
    second_prompt_label: Option<String>,
    #[serde(default)]
    second_prompt_answer: Option<String>,
    vibe_chips: Vec<String>,
    show_deck_in_connect: bool,
}

fn normalize_optional_prompt(
    label: Option<String>,
    answer: Option<String>,
) -> AppResult<(Option<String>, Option<String>)> {
    let clean_label = label
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let clean_answer = answer
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    match (clean_label, clean_answer) {
        (None, None) => Ok((None, None)),
        (Some(l), Some(a)) => {
            if a.chars().count() > 110 {
                return Err(AppError::validation_field(
                    "second_prompt_answer",
                    "Second prompt answer must be between 1 and 110 characters.",
                ));
            }
            Ok((Some(l), Some(a)))
        }
        (None, Some(_)) => Err(AppError::validation_field(
            "second_prompt_label",
            "Please choose or enter a second prompt.",
        )),
        (Some(_), None) => Err(AppError::validation_field(
            "second_prompt_answer",
            "Second prompt answer must be between 1 and 110 characters.",
        )),
    }
}

async fn put_my_deck(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<PutDeckRequest>,
) -> AppResult<Json<UserProfileResponse>> {
    let prompt_label = req.lead_prompt_label.trim();
    if prompt_label.is_empty() {
        return Err(AppError::validation_field(
            "lead_prompt_label",
            "Please choose or enter a lead prompt.",
        ));
    }
    let answer = req.lead_prompt_answer.trim();
    if answer.is_empty() || answer.chars().count() > 110 {
        return Err(AppError::validation_field(
            "lead_prompt_answer",
            "Prompt answer must be between 1 and 110 characters.",
        ));
    }
    let (second_prompt_label, second_prompt_answer) =
        normalize_optional_prompt(req.second_prompt_label, req.second_prompt_answer)?;
    let chips: Vec<String> = req
        .vibe_chips
        .into_iter()
        .map(|c| c.trim().to_string())
        .filter(|c| !c.is_empty())
        .collect();
    if chips.is_empty() || chips.len() > 4 {
        return Err(AppError::validation_field(
            "vibe_chips",
            "Select 1 to 4 vibe chips.",
        ));
    }

    let deck_id = match req.active_deck_id.trim() {
        "" => "custom",
        other => other,
    };

    sqlx::query(
        r#"
        UPDATE users
        SET active_deck_id = $2,
            lead_prompt_label = $3,
            lead_prompt_answer = $4,
            second_prompt_label = $5,
            second_prompt_answer = $6,
            vibe_chips = $7,
            show_deck_in_connect = $8,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(auth.user_id)
    .bind(deck_id)
    .bind(prompt_label)
    .bind(answer)
    .bind(second_prompt_label)
    .bind(second_prompt_answer)
    .bind(&chips)
    .bind(req.show_deck_in_connect)
    .execute(&state.db)
    .await?;

    let profile = fetch_user_profile(&state.db, auth.user_id).await?;
    Ok(Json(profile))
}

#[derive(Debug, Deserialize)]
struct PatchAboutRequest {
    gender: Option<String>,
    interests: Vec<String>,
}

async fn patch_my_about(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<PatchAboutRequest>,
) -> AppResult<Json<UserProfileResponse>> {
    let interests: Vec<String> = req
        .interests
        .into_iter()
        .map(|i| i.trim().to_string())
        .filter(|i| !i.is_empty())
        .collect();
    if interests.is_empty() || interests.len() > 6 {
        return Err(AppError::validation_field(
            "interests",
            "Select 1 to 6 interests.",
        ));
    }

    let gender = req
        .gender
        .as_deref()
        .map(str::trim)
        .filter(|g| !g.is_empty());

    sqlx::query(
        r#"
        UPDATE users
        SET gender = COALESCE($2, gender),
            interests = $3,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(auth.user_id)
    .bind(gender)
    .bind(&interests)
    .execute(&state.db)
    .await?;

    if gender.is_some() {
        state.hot_cache.patch_author(
            auth.user_id,
            &AuthorPatch {
                gender: gender.map(ToString::to_string),
                ..Default::default()
            },
        );
    }

    let profile = fetch_user_profile(&state.db, auth.user_id).await?;
    Ok(Json(profile))
}

#[derive(Debug, Deserialize)]
struct PatchPrivacyRequest {
    visibility_mode: String,
    #[serde(default)]
    mutual_reveal_enabled: Option<bool>,
    anonymous_confession_mode: bool,
}

async fn patch_my_privacy(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<PatchPrivacyRequest>,
) -> AppResult<Json<UserProfileResponse>> {
    let vis = match req.visibility_mode.as_str() {
        "campusOnly" | "matchesOnly" => req.visibility_mode.as_str(),
        _ => {
            return Err(AppError::validation_field(
                "visibility_mode",
                "Invalid visibility_mode.",
            ))
        }
    };

    sqlx::query(
        r#"
        UPDATE users
        SET visibility_mode = $2,
            mutual_reveal_enabled = COALESCE($3, mutual_reveal_enabled),
            anonymous_confession_mode = $4,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(auth.user_id)
    .bind(vis)
    .bind(req.mutual_reveal_enabled)
    .bind(req.anonymous_confession_mode)
    .execute(&state.db)
    .await?;

    let profile = fetch_user_profile(&state.db, auth.user_id).await?;
    state.hot_cache.patch_author(
        auth.user_id,
        &AuthorPatch {
            avatar_emoji: Some(profile.avatar_emoji.clone()),
            anonymous_confession_mode: Some(req.anonymous_confession_mode),
            ..Default::default()
        },
    );
    Ok(Json(profile))
}

#[derive(Debug, Deserialize)]
struct PatchNotificationsRequest {
    notif_matches: bool,
    notif_messages: bool,
    notif_confessions: bool,
}

async fn patch_my_notifications(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<PatchNotificationsRequest>,
) -> AppResult<Json<UserProfileResponse>> {
    sqlx::query(
        r#"
        UPDATE users
        SET notif_matches = $2,
            notif_messages = $3,
            notif_confessions = $4,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(auth.user_id)
    .bind(req.notif_matches)
    .bind(req.notif_messages)
    .bind(req.notif_confessions)
    .execute(&state.db)
    .await?;

    let profile = fetch_user_profile(&state.db, auth.user_id).await?;
    Ok(Json(profile))
}

#[derive(Debug, Deserialize)]
struct RegisterDeviceRequest {
    platform: String,
    push_token: String,
}

async fn register_device(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<RegisterDeviceRequest>,
) -> AppResult<StatusCode> {
    let platform = match req.platform.as_str() {
        "android" | "ios" => req.platform.as_str(),
        _ => {
            return Err(AppError::validation_field(
                "platform",
                "platform must be android or ios.",
            ))
        }
    };
    let token = req.push_token.trim();
    if token.is_empty() {
        return Err(AppError::validation_field(
            "push_token",
            "push_token cannot be empty.",
        ));
    }

    sqlx::query(
        r#"
        INSERT INTO user_devices (user_id, platform, push_token, updated_at)
        VALUES ($1, $2, $3, NOW())
        ON CONFLICT (push_token) DO UPDATE SET
            user_id = EXCLUDED.user_id,
            platform = EXCLUDED.platform,
            updated_at = NOW()
        "#,
    )
    .bind(auth.user_id)
    .bind(platform)
    .bind(token)
    .execute(&state.db)
    .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
struct SupportFeedbackRequest {
    message: String,
}

#[derive(Debug, Serialize)]
struct SupportFeedbackResponse {
    ticket_id: String,
}

async fn submit_support_feedback(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<SupportFeedbackRequest>,
) -> AppResult<Json<SupportFeedbackResponse>> {
    let message = req.message.trim();
    if message.is_empty() {
        return Err(AppError::validation_field(
            "message",
            "Feedback message cannot be empty.",
        ));
    }

    let ticket_code = format!(
        "sup_{}",
        &Uuid::new_v4().simple().to_string()[..8]
    );

    sqlx::query(
        "INSERT INTO support_tickets (ticket_code, user_id, message) VALUES ($1, $2, $3)",
    )
    .bind(&ticket_code)
    .bind(auth.user_id)
    .bind(message)
    .execute(&state.db)
    .await?;

    enqueue_admin_alert(
        &state.db,
        &state.config,
        &state.notif_notify,
        "support_ticket",
        Some(&format!("support:{ticket_code}")),
        &format!("[Trashly] New Support Ticket: {ticket_code}"),
        &format!("Ticket: {ticket_code}\nUser: {}\nMessage:\n{message}", auth.user_id),
        json!({
            "ticket_id": ticket_code,
            "user_id": auth.user_id,
        }),
    )
    .await?;

    Ok(Json(SupportFeedbackResponse {
        ticket_id: ticket_code,
    }))
}

#[derive(Debug, Deserialize)]
struct DeleteAccountRequest {
    #[serde(default)]
    confirm: bool,
}

async fn delete_my_account(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<DeleteAccountRequest>,
) -> AppResult<StatusCode> {
    if !req.confirm {
        return Err(AppError::validation_field(
            "confirm",
            "Account deletion requires confirm=true.",
        ));
    }

    // Collect user's R2 keys before cascading delete so media objects are cleaned up too
    let r2_keys: Vec<String> =
        sqlx::query_scalar("SELECT r2_key FROM media_assets WHERE user_id = $1")
            .bind(auth.user_id)
            .fetch_all(&state.db)
            .await?;

    sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(auth.user_id)
        .execute(&state.db)
        .await?;

    if !r2_keys.is_empty() {
        if state.config.is_s3_configured() {
            let s3 = state.s3.clone();
            let bucket = state.config.s3_bucket.clone();
            tokio::spawn(async move {
                for key in r2_keys {
                    let _ = s3.delete_object().bucket(&bucket).key(&key).send().await;
                }
            });
        } else {
            let local_dir = state.config.local_media_dir.clone();
            tokio::spawn(async move {
                for key in r2_keys {
                    crate::modules::media::delete_local_media_file(&local_dir, &key).await;
                }
            });
        }
    }

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activity_filter_normalizes_expected_values() {
        assert_eq!(normalize_activity_filter("all"), "all");
        assert_eq!(normalize_activity_filter("post"), "posts");
        assert_eq!(normalize_activity_filter("posts"), "posts");
        assert_eq!(normalize_activity_filter("POSTS"), "posts");
        assert_eq!(normalize_activity_filter("confession"), "confessions");
        assert_eq!(normalize_activity_filter("confessions"), "confessions");
        assert_eq!(normalize_activity_filter("other"), "all");
    }

    #[test]
    fn activity_labels_and_json_shape_match_contract() {
        assert_eq!(
            post_category_label("standard", "campus"),
            "Post · Campus Life"
        );
        assert_eq!(
            post_category_label("standard", "hostel_18k"),
            "Post · 1.8K Hostel"
        );
        assert_eq!(
            post_category_label("whisperAudio", "campus"),
            "Post · Whisper Tape"
        );
        assert_eq!(confession_status_label(true, 0), "Featured");
        assert_eq!(confession_status_label(false, 3), "Live");
        assert_eq!(confession_status_label(false, 0), "No guesses yet");

        let post_id = Uuid::nil();
        let conf_id = Uuid::from_u128(1);
        let resp = MyActivityResponse {
            items: vec![
                MyActivityItemDto {
                    id: post_id,
                    kind: "post",
                    category_label: "Post · Campus Life".to_string(),
                    time_ago: "2h ago".to_string(),
                    title: Some("Title".to_string()),
                    body: "Body".to_string(),
                    image_url: Some("https://cdn.example.com/pic.jpg".to_string()),
                    score: Some(12),
                    replies_count: Some(4),
                    target_thread_id: Some(post_id),
                    clues: None,
                    guesses_count: None,
                    status_label: None,
                    target_confession_id: None,
                },
                MyActivityItemDto {
                    id: conf_id,
                    kind: "confession",
                    category_label: "Confession · Guess Who".to_string(),
                    time_ago: "1d ago".to_string(),
                    title: None,
                    body: "Confession body".to_string(),
                    image_url: None,
                    score: None,
                    replies_count: None,
                    target_thread_id: None,
                    clues: Some(vec!["Starts with: A".to_string()]),
                    guesses_count: Some(5),
                    status_label: Some("Live".to_string()),
                    target_confession_id: Some(conf_id),
                },
            ],
            posts_count: 1,
            confessions_count: 1,
        };

        let val = serde_json::to_value(&resp).unwrap();
        assert_eq!(val["posts_count"], 1);
        assert_eq!(val["confessions_count"], 1);
        assert_eq!(val["items"][0]["kind"], "post");
        assert_eq!(val["items"][0]["image_url"], "https://cdn.example.com/pic.jpg");
        assert!(val["items"][0].get("clues").is_none());
        assert_eq!(val["items"][1]["kind"], "confession");
        assert_eq!(val["items"][1]["guesses_count"], 5);
        assert!(val["items"][1].get("title").is_none());
        assert!(val["items"][1].get("image_url").is_none());
    }

    #[test]
    fn optional_second_prompt_normalizes_and_validates() {
        assert_eq!(normalize_optional_prompt(None, None).unwrap(), (None, None));
        assert_eq!(
            normalize_optional_prompt(Some("  ".to_string()), Some("".to_string())).unwrap(),
            (None, None)
        );
        assert_eq!(
            normalize_optional_prompt(
                Some("  Ideal weekend on campus ".to_string()),
                Some(" Filter coffee at FC ".to_string()),
            )
            .unwrap(),
            (
                Some("Ideal weekend on campus".to_string()),
                Some("Filter coffee at FC".to_string()),
            )
        );
        assert!(normalize_optional_prompt(None, Some("Answer only".to_string())).is_err());
        assert!(normalize_optional_prompt(Some("Label only".to_string()), None).is_err());
        assert!(
            normalize_optional_prompt(Some("Label".to_string()), Some("x".repeat(111))).is_err()
        );
    }
}
