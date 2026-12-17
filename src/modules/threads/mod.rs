use std::collections::HashMap;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::FromRow;
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::{anti_doxx::validate_no_doxx, auth::AuthUser},
    modules::{
        feed::{fetch_single_post_row, hydrate_feed_posts, PollSummaryDto},
        notifications::{enqueue_fcm_push, FcmPushRequest},
    },
    realtime::events::ServerEvent,
    state::AppState,
    utils::{format_at_handle, format_time_ago, resolve_public_avatar_emoji},
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/threads/{thread_id}", get(get_thread_detail))
        .route("/posts/{thread_id}/comments", post(create_comment))
        .route("/comments/{comment_id}/vote", post(vote_comment))
        .route("/posts/{thread_id}/mute", post(mute_thread).delete(unmute_thread))
        .route("/posts/{thread_id}/hide", post(hide_thread).delete(unhide_thread))
}

#[derive(Debug, Clone, Serialize)]
pub struct ThreadCommentDto {
    pub id: Uuid,
    pub author_handle: String,
    pub is_op: bool,
    pub author_meta: Option<String>,
    pub badge_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_emoji: Option<String>,
    pub body: String,
    pub score: i32,
    pub is_upvoted: bool,
    pub time_ago: String,
    pub age_minutes: i64,
    pub replies: Vec<ThreadCommentDto>,
}

#[derive(Debug, Serialize)]
struct ThreadDetailDto {
    id: Uuid,
    author_handle: String,
    author_meta: String,
    author_badge: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    avatar_emoji: Option<String>,
    zone_label: Option<String>,
    title: String,
    body: String,
    image_url: Option<String>,
    image_urls: Vec<String>,
    image_caption: Option<String>,
    tags: Vec<String>,
    score: i32,
    user_vote: &'static str,
    total_responses: i32,
    is_bookmarked: bool,
    is_muted: bool,
    is_hidden: bool,
    is_reported: bool,
    poll: Option<PollSummaryDto>,
    audio_url: Option<String>,
    audio_duration_label: Option<String>,
    waveform_bars: Vec<f64>,
    comments: Vec<ThreadCommentDto>,
}

#[derive(Debug, FromRow)]
struct CommentRow {
    id: Uuid,
    author_id: Uuid,
    parent_comment_id: Option<Uuid>,
    body: String,
    score: i32,
    created_at: DateTime<Utc>,
    author_handle: Option<String>,
    author_is_nitw: bool,
    author_avatar_emoji: Option<String>,
    is_upvoted: bool,
}

#[derive(Debug, Deserialize)]
struct ThreadQuery {
    #[serde(default = "default_best")]
    sort: String,
}

fn default_best() -> String {
    "best".to_string()
}

async fn get_thread_detail(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(thread_id): Path<Uuid>,
    Query(q): Query<ThreadQuery>,
) -> AppResult<Json<ThreadDetailDto>> {
    let post_author_id: Option<Uuid> =
        sqlx::query_scalar("SELECT author_id FROM posts WHERE id = $1 AND NOT is_hidden")
            .bind(thread_id)
            .fetch_optional(&state.db)
            .await?;

    let Some(post_author_id) = post_author_id else {
        return Err(AppError::NotFound("Thread not found.".to_string()));
    };

    let row = fetch_single_post_row(&state.db, auth.user_id, thread_id).await?;
    let mut hydrated = hydrate_feed_posts(&state.db, auth.user_id, vec![row]).await?;
    let post = hydrated
        .pop()
        .ok_or_else(|| AppError::NotFound("Thread not found.".to_string()))?;

    let flags: (bool, bool, bool) = sqlx::query_as(
        r#"
        SELECT
            COALESCE((SELECT is_muted FROM post_user_states WHERE post_id = $1 AND user_id = $2), FALSE),
            COALESCE((SELECT is_hidden FROM post_user_states WHERE post_id = $1 AND user_id = $2), FALSE),
            EXISTS(SELECT 1 FROM moderation_reports WHERE target_type = 'post' AND target_id = $1 AND reporter_id = $2)
        "#,
    )
    .bind(thread_id)
    .bind(auth.user_id)
    .fetch_one(&state.db)
    .await?;

    let comment_rows: Vec<CommentRow> = sqlx::query_as(
        r#"
        SELECT
            c.id, c.author_id, c.parent_comment_id, c.body, c.score, c.created_at,
            u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
            u.avatar_emoji AS author_avatar_emoji,
            EXISTS(SELECT 1 FROM comment_votes cv WHERE cv.comment_id = c.id AND cv.user_id = $2) AS is_upvoted
        FROM comments c
        JOIN users u ON u.id = c.author_id
        WHERE c.post_id = $1
        ORDER BY c.created_at ASC, c.id ASC
        "#,
    )
    .bind(thread_id)
    .bind(auth.user_id)
    .fetch_all(&state.db)
    .await?;

    let comments = build_comment_tree(comment_rows, post_author_id, post.is_anon, &q.sort);

    Ok(Json(ThreadDetailDto {
        id: post.id,
        author_handle: post.author_handle,
        author_meta: post.time_ago,
        author_badge: post.author_badge,
        avatar_emoji: post.avatar_emoji,
        zone_label: None,
        title: post.title,
        body: post.body,
        image_url: post.image_url,
        image_urls: post.image_urls,
        image_caption: None,
        tags: post.tags,
        score: post.score,
        user_vote: post.user_vote,
        total_responses: post.comment_count,
        is_bookmarked: post.is_bookmarked,
        is_muted: flags.0,
        is_hidden: flags.1,
        is_reported: flags.2,
        poll: post.poll,
        audio_url: post.audio_url,
        audio_duration_label: post.audio_duration_label,
        waveform_bars: post.waveform_bars,
        comments,
    }))
}

fn build_comment_tree(
    rows: Vec<CommentRow>,
    post_author_id: Uuid,
    post_is_anon: bool,
    sort: &str,
) -> Vec<ThreadCommentDto> {
    let now = Utc::now();
    let mut children_map: HashMap<Option<Uuid>, Vec<ThreadCommentDto>> = HashMap::new();

    for row in rows {
        let is_op = row.author_id == post_author_id;
        let author_handle = if post_is_anon && is_op {
            "@op_anon".to_string()
        } else {
            format_at_handle(row.author_handle.as_deref())
        };
        let badge_label = if is_op {
            Some("OP".to_string())
        } else if row.author_is_nitw {
            Some("Verified".to_string())
        } else {
            None
        };
        let avatar_emoji =
            resolve_public_avatar_emoji(post_is_anon && is_op, row.author_avatar_emoji.as_deref());
        let age_minutes = now
            .signed_duration_since(row.created_at)
            .num_minutes()
            .max(0);
        let dto = ThreadCommentDto {
            id: row.id,
            author_handle,
            is_op,
            author_meta: Some(format_time_ago(row.created_at)),
            badge_label,
            avatar_emoji,
            body: row.body,
            score: row.score,
            is_upvoted: row.is_upvoted,
            time_ago: format_time_ago(row.created_at),
            age_minutes,
            replies: Vec::new(),
        };
        children_map
            .entry(row.parent_comment_id)
            .or_default()
            .push(dto);
    }

    fn attach(
        parent_id: Option<Uuid>,
        map: &mut HashMap<Option<Uuid>, Vec<ThreadCommentDto>>,
        sort: &str,
    ) -> Vec<ThreadCommentDto> {
        let mut nodes = map.remove(&parent_id).unwrap_or_default();
        for node in &mut nodes {
            node.replies = attach(Some(node.id), map, sort);
        }
        if parent_id.is_none() {
            match sort {
                "top_rated" => {
                    nodes.sort_by(|a, b| {
                        b.score
                            .cmp(&a.score)
                            .then_with(|| a.age_minutes.cmp(&b.age_minutes))
                    });
                }
                "newest" => {
                    nodes.sort_by(|a, b| a.age_minutes.cmp(&b.age_minutes));
                }
                _ => {
                    nodes.sort_by(|a, b| {
                        let aw = a.score + (a.replies.len() as i32 * 4);
                        let bw = b.score + (b.replies.len() as i32 * 4);
                        bw.cmp(&aw).then_with(|| a.age_minutes.cmp(&b.age_minutes))
                    });
                }
            }
        }
        nodes
    }

    attach(None, &mut children_map, sort)
}

#[derive(Debug, Deserialize)]
struct CreateCommentRequest {
    body: String,
    #[serde(default)]
    parent_comment_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
struct CreateCommentResponse {
    comment: ThreadCommentDto,
    total_responses: i32,
}

async fn create_comment(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(thread_id): Path<Uuid>,
    Json(req): Json<CreateCommentRequest>,
) -> AppResult<(StatusCode, Json<CreateCommentResponse>)> {
    let body = req.body.trim();
    if body.is_empty() {
        return Err(AppError::validation_field(
            "body",
            "Reply cannot be empty.",
        ));
    }
    validate_no_doxx(body, Some("body"))?;

    let mut tx = state.db.begin().await?;

    let post_row: Option<(Uuid, bool, i32)> = sqlx::query_as(
        "SELECT author_id, is_anon, score FROM posts WHERE id = $1 AND NOT is_hidden FOR UPDATE",
    )
    .bind(thread_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((post_author_id, post_is_anon, post_score)) = post_row else {
        return Err(AppError::NotFound("Thread not found.".to_string()));
    };

    let mut parent_author_id: Option<Uuid> = None;
    if let Some(pid) = req.parent_comment_id {
        let p_auth: Option<Uuid> = sqlx::query_scalar(
            "SELECT author_id FROM comments WHERE id = $1 AND post_id = $2",
        )
        .bind(pid)
        .bind(thread_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(pa) = p_auth else {
            return Err(AppError::NotFound("Parent comment not found.".to_string()));
        };
        parent_author_id = Some(pa);
    }

    let comment_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO comments (post_id, author_id, parent_comment_id, body, score)
        VALUES ($1, $2, $3, $4, 1)
        RETURNING id
        "#,
    )
    .bind(thread_id)
    .bind(auth.user_id)
    .bind(req.parent_comment_id)
    .bind(body)
    .fetch_one(&mut *tx)
    .await?;

    // Author starts upvoted on their own comment
    sqlx::query("INSERT INTO comment_votes (comment_id, user_id) VALUES ($1, $2)")
        .bind(comment_id)
        .bind(auth.user_id)
        .execute(&mut *tx)
        .await?;

    let total_responses: i32 = sqlx::query_scalar(
        "UPDATE posts SET comment_count = comment_count + 1 WHERE id = $1 RETURNING comment_count",
    )
    .bind(thread_id)
    .fetch_one(&mut *tx)
    .await?;

    let handle: Option<String> =
        sqlx::query_scalar("SELECT handle FROM users WHERE id = $1")
            .bind(auth.user_id)
            .fetch_optional(&mut *tx)
            .await?
            .flatten();

    tx.commit().await?;
    state.hot_cache.invalidate_feeds();

    state.ws_hub.broadcast(ServerEvent::new(
        "feed.post.metrics",
        json!({
            "post_id": thread_id,
            "score": post_score,
            "comment_count": total_responses,
        }),
    ));

    // Notify post author and/or parent comment author if not muted
    let mut notify_targets = Vec::new();
    if post_author_id != auth.user_id {
        notify_targets.push(post_author_id);
    }
    if let Some(pa) = parent_author_id {
        if pa != auth.user_id && !notify_targets.contains(&pa) {
            notify_targets.push(pa);
        }
    }

    for target_uid in notify_targets {
        let is_muted: bool = sqlx::query_scalar(
            "SELECT COALESCE((SELECT is_muted FROM post_user_states WHERE post_id = $1 AND user_id = $2), FALSE)",
        )
        .bind(thread_id)
        .bind(target_uid)
        .fetch_one(&state.db)
        .await?;
        if !is_muted {
            let preview: String = body.chars().take(80).collect();
            let _ = enqueue_fcm_push(
                &state.db,
                &state.notif_notify,
                FcmPushRequest {
                    recipient_user_id: target_uid,
                    category: "thread_reply".to_string(),
                    channel_id: "confessions".to_string(),
                    title: "New reply on your thread".to_string(),
                    body: preview,
                    route: format!("/thread/{thread_id}"),
                    entity_id: Some(thread_id.to_string()),
                    chat_id: None,
                    run_at: None,
                },
            )
            .await;
        }
    }

    let is_op = auth.user_id == post_author_id;
    let author_handle = if post_is_anon && is_op {
        "@op_anon".to_string()
    } else {
        format_at_handle(handle.as_deref())
    };

    Ok((
        StatusCode::CREATED,
        Json(CreateCommentResponse {
            comment: ThreadCommentDto {
                id: comment_id,
                author_handle,
                is_op,
                author_meta: Some("Just now".to_string()),
                badge_label: if is_op { Some("OP".to_string()) } else { None },
                avatar_emoji: None,
                body: body.to_string(),
                score: 1,
                is_upvoted: true,
                time_ago: "Just now".to_string(),
                age_minutes: 0,
                replies: Vec::new(),
            },
            total_responses,
        }),
    ))
}

#[derive(Debug, Deserialize)]
struct CommentVoteRequest {
    direction: String,
}

#[derive(Debug, Serialize)]
struct CommentVoteResponse {
    comment_id: Uuid,
    score: i32,
    is_upvoted: bool,
}

async fn vote_comment(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(comment_id): Path<Uuid>,
    Json(req): Json<CommentVoteRequest>,
) -> AppResult<Json<CommentVoteResponse>> {
    let upvote = match req.direction.as_str() {
        "up" => true,
        "none" => false,
        _ => {
            return Err(AppError::validation_field(
                "direction",
                "direction must be up or none.",
            ))
        }
    };

    let mut tx = state.db.begin().await?;
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM comments WHERE id = $1)")
            .bind(comment_id)
            .fetch_one(&mut *tx)
            .await?;
    if !exists {
        return Err(AppError::NotFound("Comment not found.".to_string()));
    }

    if upvote {
        sqlx::query(
            "INSERT INTO comment_votes (comment_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(comment_id)
        .bind(auth.user_id)
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query("DELETE FROM comment_votes WHERE comment_id = $1 AND user_id = $2")
            .bind(comment_id)
            .bind(auth.user_id)
            .execute(&mut *tx)
            .await?;
    }

    let score: i32 = sqlx::query_scalar(
        "SELECT COUNT(*)::int FROM comment_votes WHERE comment_id = $1",
    )
    .bind(comment_id)
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query("UPDATE comments SET score = $2 WHERE id = $1")
        .bind(comment_id)
        .bind(score)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;

    Ok(Json(CommentVoteResponse {
        comment_id,
        score,
        is_upvoted: upvote,
    }))
}

#[derive(Debug, Serialize)]
struct MuteResponse {
    is_muted: bool,
}

async fn mute_thread(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(thread_id): Path<Uuid>,
) -> AppResult<Json<MuteResponse>> {
    sqlx::query(
        r#"
        INSERT INTO post_user_states (post_id, user_id, is_muted, updated_at)
        VALUES ($1, $2, TRUE, NOW())
        ON CONFLICT (post_id, user_id) DO UPDATE SET is_muted = TRUE, updated_at = NOW()
        "#,
    )
    .bind(thread_id)
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;
    Ok(Json(MuteResponse { is_muted: true }))
}

async fn unmute_thread(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(thread_id): Path<Uuid>,
) -> AppResult<Json<MuteResponse>> {
    sqlx::query(
        "UPDATE post_user_states SET is_muted = FALSE, updated_at = NOW() WHERE post_id = $1 AND user_id = $2",
    )
    .bind(thread_id)
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;
    Ok(Json(MuteResponse { is_muted: false }))
}

#[derive(Debug, Serialize)]
struct HideResponse {
    is_hidden: bool,
}

async fn hide_thread(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(thread_id): Path<Uuid>,
) -> AppResult<Json<HideResponse>> {
    sqlx::query(
        r#"
        INSERT INTO post_user_states (post_id, user_id, is_hidden, updated_at)
        VALUES ($1, $2, TRUE, NOW())
        ON CONFLICT (post_id, user_id) DO UPDATE SET is_hidden = TRUE, updated_at = NOW()
        "#,
    )
    .bind(thread_id)
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;
    Ok(Json(HideResponse { is_hidden: true }))
}

async fn unhide_thread(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(thread_id): Path<Uuid>,
) -> AppResult<Json<HideResponse>> {
    sqlx::query(
        "UPDATE post_user_states SET is_hidden = FALSE, updated_at = NOW() WHERE post_id = $1 AND user_id = $2",
    )
    .bind(thread_id)
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;
    Ok(Json(HideResponse { is_hidden: false }))
}
