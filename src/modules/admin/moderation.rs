use std::collections::HashMap;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{delete, get, patch},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::FromRow;
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::AdminUser,
    modules::admin::record_audit_log,
    pagination::{clamp_limit, Cursor, PaginatedResponse},
    realtime::events::ServerEvent,
    state::AppState,
    utils::format_at_handle,
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/admin/posts", get(list_posts))
        .route(
            "/admin/posts/{post_id}",
            get(get_post_detail).delete(delete_post),
        )
        .route("/admin/posts/{post_id}/visibility", patch(set_post_visibility))
        .route("/admin/comments/{comment_id}", delete(delete_comment))
        .route("/admin/confessions", get(list_confessions))
        .route(
            "/admin/confessions/{confession_id}",
            get(get_confession_detail).delete(delete_confession),
        )
        .route(
            "/admin/confessions/{confession_id}/visibility",
            patch(set_confession_visibility),
        )
        .route("/admin/guesses/{guess_id}", delete(delete_guess))
        .route("/admin/reports", get(list_reports))
        .route("/admin/reports/{report_id}", patch(update_report))
        .route("/admin/support/tickets", get(list_support_tickets))
        .route(
            "/admin/support/tickets/{ticket_id}",
            patch(update_support_ticket),
        )
        .route("/admin/audit-logs", get(list_audit_logs))
}

#[derive(Debug, Deserialize)]
struct ListPostsQuery {
    #[serde(default = "default_all")]
    filter: String,
    q: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

fn default_all() -> String {
    "all".to_string()
}

#[derive(Debug, FromRow)]
struct AdminPostRow {
    id: Uuid,
    kind: String,
    audience: String,
    is_anon: bool,
    author_id: Uuid,
    author_handle: Option<String>,
    title: String,
    body: String,
    tags: Vec<String>,
    image_urls: Vec<String>,
    audio_url: Option<String>,
    poll_question: Option<String>,
    score: i32,
    comment_count: i32,
    is_hidden: bool,
    reports_count: i64,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AdminPostDto {
    pub id: Uuid,
    pub kind: String,
    pub audience: String,
    pub is_anon: bool,
    pub author_id: Uuid,
    pub author_handle: String,
    pub title: String,
    pub body: String,
    pub tags: Vec<String>,
    pub image_urls: Vec<String>,
    pub audio_url: Option<String>,
    pub poll_question: Option<String>,
    pub score: i32,
    pub comment_count: i32,
    pub is_hidden: bool,
    pub reports_count: i64,
    pub created_at: DateTime<Utc>,
}

impl From<AdminPostRow> for AdminPostDto {
    fn from(r: AdminPostRow) -> Self {
        let author_handle = if r.is_anon {
            "@anonymous".to_string()
        } else {
            format_at_handle(r.author_handle.as_deref())
        };
        Self {
            id: r.id,
            kind: r.kind,
            audience: r.audience,
            is_anon: r.is_anon,
            author_id: r.author_id,
            author_handle,
            title: r.title,
            body: r.body,
            tags: r.tags,
            image_urls: r.image_urls,
            audio_url: r.audio_url,
            poll_question: r.poll_question,
            score: r.score,
            comment_count: r.comment_count,
            is_hidden: r.is_hidden,
            reports_count: r.reports_count,
            created_at: r.created_at,
        }
    }
}

async fn list_posts(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<ListPostsQuery>,
) -> AppResult<Json<PaginatedResponse<AdminPostDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let filter = match q.filter.as_str() {
        "hidden" | "reported" | "movies" | "whisper" => q.filter.as_str(),
        _ => "all",
    };
    let like = q
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{s}%"));

    let rows: Vec<AdminPostRow> = sqlx::query_as(
        r#"
        SELECT
            p.id, p.kind, p.audience, p.is_anon, p.author_id,
            u.handle AS author_handle,
            p.title, p.body, p.tags, p.image_urls, p.audio_url, p.poll_question,
            p.score, p.comment_count, p.is_hidden,
            (SELECT COUNT(*)::bigint FROM moderation_reports mr WHERE mr.target_type = 'post' AND mr.target_id = p.id) AS reports_count,
            p.created_at
        FROM posts p
        JOIN users u ON u.id = p.author_id
        WHERE (
            $1 = 'all'
            OR ($1 = 'hidden' AND p.is_hidden)
            OR ($1 = 'reported' AND EXISTS(SELECT 1 FROM moderation_reports mr WHERE mr.target_type = 'post' AND mr.target_id = p.id))
            OR ($1 = 'movies' AND p.kind = 'movies')
            OR ($1 = 'whisper' AND p.kind = 'whisperAudio')
        )
        AND (
            $2::text IS NULL
            OR p.title ILIKE $2
            OR p.body ILIKE $2
            OR array_to_string(p.tags, ' ') ILIKE $2
            OR (NOT p.is_anon AND COALESCE(u.handle, '') ILIKE $2)
        )
        AND (NOT $3 OR (p.created_at, p.id) < ($4, $5))
        ORDER BY p.created_at DESC, p.id DESC
        LIMIT $6
        "#,
    )
    .bind(filter)
    .bind(&like)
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
                created_at: last.created_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    Ok(Json(PaginatedResponse {
        items: trimmed.into_iter().map(Into::into).collect(),
        next_cursor,
    }))
}

#[derive(Debug, Clone, Serialize)]
pub struct AdminCommentDto {
    pub id: Uuid,
    pub parent_comment_id: Option<Uuid>,
    pub author_id: Uuid,
    pub author_handle: String,
    pub is_op: bool,
    pub body: String,
    pub score: i32,
    pub created_at: DateTime<Utc>,
    pub replies: Vec<AdminCommentDto>,
}

#[derive(Debug, Serialize)]
struct AdminPostDetailDto {
    post: AdminPostDto,
    comments: Vec<AdminCommentDto>,
}

#[derive(Debug, FromRow)]
struct AdminCommentRow {
    id: Uuid,
    parent_comment_id: Option<Uuid>,
    author_id: Uuid,
    author_handle: Option<String>,
    body: String,
    score: i32,
    created_at: DateTime<Utc>,
}

async fn get_post_detail(
    _admin: AdminUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
) -> AppResult<Json<AdminPostDetailDto>> {
    let post_row: AdminPostRow = sqlx::query_as(
        r#"
        SELECT
            p.id, p.kind, p.audience, p.is_anon, p.author_id,
            u.handle AS author_handle,
            p.title, p.body, p.tags, p.image_urls, p.audio_url, p.poll_question,
            p.score, p.comment_count, p.is_hidden,
            (SELECT COUNT(*)::bigint FROM moderation_reports mr WHERE mr.target_type = 'post' AND mr.target_id = p.id) AS reports_count,
            p.created_at
        FROM posts p
        JOIN users u ON u.id = p.author_id
        WHERE p.id = $1
        "#,
    )
    .bind(post_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Post not found.".to_string()))?;

    let comment_rows: Vec<AdminCommentRow> = sqlx::query_as(
        r#"
        SELECT
            c.id, c.parent_comment_id, c.author_id, u.handle AS author_handle,
            c.body, c.score, c.created_at
        FROM comments c
        JOIN users u ON u.id = c.author_id
        WHERE c.post_id = $1
        ORDER BY c.created_at ASC, c.id ASC
        "#,
    )
    .bind(post_id)
    .fetch_all(&state.db)
    .await?;

    let post_author_id = post_row.author_id;
    let post_is_anon = post_row.is_anon;
    let comments = build_admin_comment_tree(comment_rows, post_author_id, post_is_anon);

    Ok(Json(AdminPostDetailDto {
        post: post_row.into(),
        comments,
    }))
}

fn build_admin_comment_tree(
    rows: Vec<AdminCommentRow>,
    post_author_id: Uuid,
    post_is_anon: bool,
) -> Vec<AdminCommentDto> {
    let mut children: HashMap<Option<Uuid>, Vec<AdminCommentDto>> = HashMap::new();
    for r in rows {
        let is_op = r.author_id == post_author_id;
        let author_handle = if post_is_anon && is_op {
            "@op_anon".to_string()
        } else {
            format_at_handle(r.author_handle.as_deref())
        };
        children
            .entry(r.parent_comment_id)
            .or_default()
            .push(AdminCommentDto {
                id: r.id,
                parent_comment_id: r.parent_comment_id,
                author_id: r.author_id,
                author_handle,
                is_op,
                body: r.body,
                score: r.score,
                created_at: r.created_at,
                replies: Vec::new(),
            });
    }

    fn attach(
        parent_id: Option<Uuid>,
        map: &mut HashMap<Option<Uuid>, Vec<AdminCommentDto>>,
    ) -> Vec<AdminCommentDto> {
        let mut nodes = map.remove(&parent_id).unwrap_or_default();
        for n in &mut nodes {
            n.replies = attach(Some(n.id), map);
        }
        nodes
    }

    attach(None, &mut children)
}

#[derive(Debug, Deserialize)]
struct VisibilityRequest {
    is_hidden: bool,
}

#[derive(Debug, Serialize)]
struct VisibilityResponse {
    id: Uuid,
    is_hidden: bool,
}

async fn set_post_visibility(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
    Json(req): Json<VisibilityRequest>,
) -> AppResult<Json<VisibilityResponse>> {
    let result = sqlx::query("UPDATE posts SET is_hidden = $2 WHERE id = $1")
        .bind(post_id)
        .bind(req.is_hidden)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Post not found.".to_string()));
    }

    state.hot_cache.invalidate_feeds();
    state.hot_cache.invalidate_discovery();

    record_audit_log(
        &state.db,
        admin.admin_id,
        "post.set_visibility",
        "post",
        &post_id.to_string(),
        json!({ "is_hidden": req.is_hidden }),
    )
    .await;

    Ok(Json(VisibilityResponse {
        id: post_id,
        is_hidden: req.is_hidden,
    }))
}

async fn delete_post(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
) -> AppResult<StatusCode> {
    let mut tx = state.db.begin().await?;

    let post_media: Option<(Vec<String>, Option<String>)> =
        sqlx::query_as("SELECT image_urls, audio_media_id FROM posts WHERE id = $1")
            .bind(post_id)
            .fetch_optional(&mut *tx)
            .await?;

    let Some((image_urls, audio_media_id)) = post_media else {
        return Err(AppError::NotFound("Post not found.".to_string()));
    };

    let mut media_keys_to_delete: Vec<String> = Vec::new();
    if let Some(ref audio_id) = audio_media_id {
        let keys: Vec<String> =
            sqlx::query_scalar("DELETE FROM media_assets WHERE id = $1 RETURNING r2_key")
                .bind(audio_id)
                .fetch_all(&mut *tx)
                .await?;
        media_keys_to_delete.extend(keys);
    }
    if !image_urls.is_empty() {
        let keys: Vec<String> = sqlx::query_scalar(
            "DELETE FROM media_assets WHERE public_url = ANY($1) RETURNING r2_key",
        )
        .bind(&image_urls)
        .fetch_all(&mut *tx)
        .await?;
        media_keys_to_delete.extend(keys);
    }

    sqlx::query("DELETE FROM post_votes WHERE post_id = $1")
        .bind(post_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM post_user_states WHERE post_id = $1")
        .bind(post_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        UPDATE moderation_reports
        SET status = 'resolved',
            resolved_by_admin_id = $2,
            resolution_note = COALESCE(resolution_note, 'Content deleted by administrator'),
            resolved_at = COALESCE(resolved_at, NOW())
        WHERE target_type = 'post' AND target_id = $1 AND status = 'pending'
        "#,
    )
    .bind(post_id)
    .bind(admin.admin_id)
    .execute(&mut *tx)
    .await?;

    sqlx::query("DELETE FROM posts WHERE id = $1")
        .bind(post_id)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_all_content();

    spawn_media_object_cleanup(&state, media_keys_to_delete);

    record_audit_log(
        &state.db,
        admin.admin_id,
        "post.delete",
        "post",
        &post_id.to_string(),
        json!({}),
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize)]
struct DeleteCommentResponse {
    deleted: bool,
    comment_id: Uuid,
    post_id: Uuid,
    comment_count: i32,
}

async fn delete_comment(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(comment_id): Path<Uuid>,
) -> AppResult<Json<DeleteCommentResponse>> {
    let mut tx = state.db.begin().await?;

    let post_id: Option<Uuid> =
        sqlx::query_scalar("DELETE FROM comments WHERE id = $1 RETURNING post_id")
            .bind(comment_id)
            .fetch_optional(&mut *tx)
            .await?;

    let Some(post_id) = post_id else {
        return Err(AppError::NotFound("Comment not found.".to_string()));
    };

    let (comment_count, post_score): (i32, i32) = sqlx::query_as(
        r#"
        UPDATE posts
        SET comment_count = (SELECT COUNT(*)::int FROM comments WHERE post_id = $1)
        WHERE id = $1
        RETURNING comment_count, score
        "#,
    )
    .bind(post_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_feeds();

    state.ws_hub.broadcast(ServerEvent::new(
        "feed.post.metrics",
        json!({
            "post_id": post_id,
            "score": post_score,
            "comment_count": comment_count,
        }),
    ));

    record_audit_log(
        &state.db,
        admin.admin_id,
        "comment.delete",
        "comment",
        &comment_id.to_string(),
        json!({ "post_id": post_id }),
    )
    .await;

    Ok(Json(DeleteCommentResponse {
        deleted: true,
        comment_id,
        post_id,
        comment_count,
    }))
}

#[derive(Debug, Deserialize)]
struct ListConfessionsQuery {
    #[serde(default = "default_all")]
    filter: String,
    q: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, FromRow)]
struct AdminConfessionRow {
    id: Uuid,
    number: i32,
    author_id: Uuid,
    author_handle: Option<String>,
    anonymous_confession_mode: bool,
    confession_title: String,
    body: String,
    first_letter_clue: Option<String>,
    branch_clue: Option<String>,
    custom_clues: Option<Vec<String>>,
    post_without_clues: bool,
    score: i32,
    guess_count: i32,
    is_featured: bool,
    is_hidden: bool,
    reports_count: i64,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AdminConfessionDto {
    pub id: Uuid,
    pub number: i32,
    pub author_id: Uuid,
    pub author_handle: String,
    pub confession_title: String,
    pub body: String,
    pub first_letter_clue: Option<String>,
    pub branch_clue: Option<String>,
    pub custom_clues: Option<Vec<String>>,
    pub post_without_clues: bool,
    pub score: i32,
    pub guess_count: i32,
    pub is_featured: bool,
    pub is_hidden: bool,
    pub reports_count: i64,
    pub created_at: DateTime<Utc>,
}

impl From<AdminConfessionRow> for AdminConfessionDto {
    fn from(r: AdminConfessionRow) -> Self {
        let author_handle = if r.anonymous_confession_mode {
            "@anonymous".to_string()
        } else {
            format_at_handle(r.author_handle.as_deref())
        };
        Self {
            id: r.id,
            number: r.number,
            author_id: r.author_id,
            author_handle,
            confession_title: r.confession_title,
            body: r.body,
            first_letter_clue: r.first_letter_clue,
            branch_clue: r.branch_clue,
            custom_clues: r.custom_clues,
            post_without_clues: r.post_without_clues,
            score: r.score,
            guess_count: r.guess_count,
            is_featured: r.is_featured,
            is_hidden: r.is_hidden,
            reports_count: r.reports_count,
            created_at: r.created_at,
        }
    }
}

async fn list_confessions(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<ListConfessionsQuery>,
) -> AppResult<Json<PaginatedResponse<AdminConfessionDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let filter = match q.filter.as_str() {
        "hidden" | "reported" => q.filter.as_str(),
        _ => "all",
    };
    let like = q
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{s}%"));

    let rows: Vec<AdminConfessionRow> = sqlx::query_as(
        r#"
        SELECT
            c.id, c.number, c.author_id,
            u.handle AS author_handle, u.anonymous_confession_mode,
            c.confession_title, c.body, c.first_letter_clue, c.branch_clue, c.custom_clues,
            c.post_without_clues, c.score, c.guess_count, c.is_featured, c.is_hidden,
            (SELECT COUNT(*)::bigint FROM moderation_reports mr WHERE mr.target_type = 'post' AND mr.target_id = c.id) AS reports_count,
            c.created_at
        FROM confessions c
        JOIN users u ON u.id = c.author_id
        WHERE (
            $1 = 'all'
            OR ($1 = 'hidden' AND c.is_hidden)
            OR ($1 = 'reported' AND EXISTS(SELECT 1 FROM moderation_reports mr WHERE mr.target_type = 'post' AND mr.target_id = c.id))
        )
        AND (
            $2::text IS NULL
            OR c.body ILIKE $2
            OR COALESCE(c.confession_title, '') ILIKE $2
            OR ('#' || c.number::text) ILIKE $2
            OR COALESCE(c.branch_clue, '') ILIKE $2
        )
        AND (NOT $3 OR (c.created_at, c.id) < ($4, $5))
        ORDER BY c.created_at DESC, c.id DESC
        LIMIT $6
        "#,
    )
    .bind(filter)
    .bind(&like)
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
                created_at: last.created_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    Ok(Json(PaginatedResponse {
        items: trimmed.into_iter().map(Into::into).collect(),
        next_cursor,
    }))
}

#[derive(Debug, FromRow)]
struct AdminGuessRow {
    id: Uuid,
    author_id: Uuid,
    alias_number: i32,
    guess_text: String,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AdminGuessDto {
    pub id: Uuid,
    pub author_id: Uuid,
    pub alias: String,
    pub guess_text: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct AdminConfessionDetailDto {
    confession: AdminConfessionDto,
    guesses: Vec<AdminGuessDto>,
}

async fn get_confession_detail(
    _admin: AdminUser,
    State(state): State<AppState>,
    Path(confession_id): Path<Uuid>,
) -> AppResult<Json<AdminConfessionDetailDto>> {
    let row: AdminConfessionRow = sqlx::query_as(
        r#"
        SELECT
            c.id, c.number, c.author_id,
            u.handle AS author_handle, u.anonymous_confession_mode,
            c.confession_title, c.body, c.first_letter_clue, c.branch_clue, c.custom_clues,
            c.post_without_clues, c.score, c.guess_count, c.is_featured, c.is_hidden,
            (SELECT COUNT(*)::bigint FROM moderation_reports mr WHERE mr.target_type = 'post' AND mr.target_id = c.id) AS reports_count,
            c.created_at
        FROM confessions c
        JOIN users u ON u.id = c.author_id
        WHERE c.id = $1
        "#,
    )
    .bind(confession_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Confession not found.".to_string()))?;

    let guess_rows: Vec<AdminGuessRow> = sqlx::query_as(
        r#"
        SELECT id, author_id, alias_number, guess_text, created_at
        FROM confession_guesses
        WHERE confession_id = $1
        ORDER BY created_at DESC, id DESC
        LIMIT 200
        "#,
    )
    .bind(confession_id)
    .fetch_all(&state.db)
    .await?;

    let guesses = guess_rows
        .into_iter()
        .map(|g| AdminGuessDto {
            id: g.id,
            author_id: g.author_id,
            alias: format!("#Alias{}", g.alias_number),
            guess_text: g.guess_text,
            created_at: g.created_at,
        })
        .collect();

    Ok(Json(AdminConfessionDetailDto {
        confession: row.into(),
        guesses,
    }))
}

async fn set_confession_visibility(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(confession_id): Path<Uuid>,
    Json(req): Json<VisibilityRequest>,
) -> AppResult<Json<VisibilityResponse>> {
    let result = sqlx::query("UPDATE confessions SET is_hidden = $2 WHERE id = $1")
        .bind(confession_id)
        .bind(req.is_hidden)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Confession not found.".to_string()));
    }

    state.hot_cache.invalidate_all_content();

    record_audit_log(
        &state.db,
        admin.admin_id,
        "confession.set_visibility",
        "confession",
        &confession_id.to_string(),
        json!({ "is_hidden": req.is_hidden }),
    )
    .await;

    Ok(Json(VisibilityResponse {
        id: confession_id,
        is_hidden: req.is_hidden,
    }))
}

async fn delete_confession(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(confession_id): Path<Uuid>,
) -> AppResult<StatusCode> {
    let mut tx = state.db.begin().await?;

    let was_featured: Option<bool> =
        sqlx::query_scalar("DELETE FROM confessions WHERE id = $1 RETURNING is_featured")
            .bind(confession_id)
            .fetch_optional(&mut *tx)
            .await?;

    let Some(was_featured) = was_featured else {
        return Err(AppError::NotFound("Confession not found.".to_string()));
    };

    sqlx::query("DELETE FROM post_votes WHERE post_id = $1")
        .bind(confession_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM post_user_states WHERE post_id = $1")
        .bind(confession_id)
        .execute(&mut *tx)
        .await?;

    if was_featured {
        sqlx::query(
            r#"
            UPDATE confessions
            SET is_featured = TRUE
            WHERE id = (
                SELECT id FROM confessions
                WHERE NOT is_hidden
                ORDER BY created_at DESC, id DESC
                LIMIT 1
            )
            "#,
        )
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query(
        r#"
        UPDATE moderation_reports
        SET status = 'resolved',
            resolved_by_admin_id = $2,
            resolution_note = COALESCE(resolution_note, 'Confession deleted by administrator'),
            resolved_at = COALESCE(resolved_at, NOW())
        WHERE target_type = 'post' AND target_id = $1 AND status = 'pending'
        "#,
    )
    .bind(confession_id)
    .bind(admin.admin_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_all_content();

    record_audit_log(
        &state.db,
        admin.admin_id,
        "confession.delete",
        "confession",
        &confession_id.to_string(),
        json!({}),
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize)]
struct DeleteGuessResponse {
    deleted: bool,
    guess_id: Uuid,
    confession_id: Uuid,
    guess_count: i32,
}

async fn delete_guess(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(guess_id): Path<Uuid>,
) -> AppResult<Json<DeleteGuessResponse>> {
    let mut tx = state.db.begin().await?;

    let confession_id: Option<Uuid> =
        sqlx::query_scalar("DELETE FROM confession_guesses WHERE id = $1 RETURNING confession_id")
            .bind(guess_id)
            .fetch_optional(&mut *tx)
            .await?;

    let Some(confession_id) = confession_id else {
        return Err(AppError::NotFound("Confession guess not found.".to_string()));
    };

    let (guess_count, score): (i32, i32) = sqlx::query_as(
        r#"
        UPDATE confessions
        SET guess_count = (SELECT COUNT(*)::int FROM confession_guesses WHERE confession_id = $1)
        WHERE id = $1
        RETURNING guess_count, score
        "#,
    )
    .bind(confession_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_confessions();
    state.hot_cache.invalidate_feeds();

    state.ws_hub.broadcast(ServerEvent::new(
        "feed.post.metrics",
        json!({
            "post_id": confession_id,
            "score": score,
            "comment_count": guess_count,
        }),
    ));

    record_audit_log(
        &state.db,
        admin.admin_id,
        "confession_guess.delete",
        "confession_guess",
        &guess_id.to_string(),
        json!({ "confession_id": confession_id }),
    )
    .await;

    Ok(Json(DeleteGuessResponse {
        deleted: true,
        guess_id,
        confession_id,
        guess_count,
    }))
}

#[derive(Debug, Deserialize)]
struct ListReportsQuery {
    #[serde(default = "default_pending")]
    status: String,
    #[serde(default = "default_all")]
    target_type: String,
    cursor: Option<String>,
    limit: Option<i64>,
}

fn default_pending() -> String {
    "pending".to_string()
}

#[derive(Debug, FromRow)]
struct AdminReportRow {
    id: Uuid,
    target_type: String,
    target_id: Uuid,
    reporter_id: Uuid,
    reporter_handle: Option<String>,
    reported_user_id: Option<Uuid>,
    reported_user_handle: Option<String>,
    target_preview: Option<String>,
    reason: String,
    details: Option<String>,
    status: String,
    resolution_note: Option<String>,
    resolved_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AdminReportDto {
    pub id: Uuid,
    pub target_type: String,
    pub target_id: Uuid,
    pub reporter_id: Uuid,
    pub reporter_handle: String,
    pub reported_user_id: Option<Uuid>,
    pub reported_user_handle: Option<String>,
    /// Populated ONLY for post/confession targets; strictly NULL for chat reports (chats stay private).
    pub target_preview: Option<String>,
    pub reason: String,
    pub details: Option<String>,
    pub status: String,
    pub resolution_note: Option<String>,
    pub resolved_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

impl From<AdminReportRow> for AdminReportDto {
    fn from(r: AdminReportRow) -> Self {
        let target_preview = if r.target_type == "chat" {
            None
        } else {
            r.target_preview
        };
        Self {
            id: r.id,
            target_type: r.target_type,
            target_id: r.target_id,
            reporter_id: r.reporter_id,
            reporter_handle: format_at_handle(r.reporter_handle.as_deref()),
            reported_user_id: r.reported_user_id,
            reported_user_handle: r
                .reported_user_handle
                .map(|h| format_at_handle(Some(&h))),
            target_preview,
            reason: r.reason,
            details: r.details,
            status: r.status,
            resolution_note: r.resolution_note,
            resolved_at: r.resolved_at,
            created_at: r.created_at,
        }
    }
}

async fn list_reports(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<ListReportsQuery>,
) -> AppResult<Json<PaginatedResponse<AdminReportDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let status_filter = match q.status.as_str() {
        "pending" | "resolved" | "dismissed" | "all" => q.status.as_str(),
        _ => "pending",
    };
    let type_filter = match q.target_type.as_str() {
        "post" | "user" | "chat" | "all" => q.target_type.as_str(),
        _ => "all",
    };

    // PRIVACY GUARANTEE: Never reads `messages` or `conversations.last_message_preview`!
    // For `chat` reports, only identifies the peer user_id/handle for moderation action.
    let rows: Vec<AdminReportRow> = sqlx::query_as(
        r#"
        SELECT
            mr.id,
            mr.target_type,
            mr.target_id,
            mr.reporter_id,
            rep.handle AS reporter_handle,
            CASE
                WHEN mr.target_type = 'user' THEN mr.target_id
                WHEN mr.target_type = 'post' THEN COALESCE(p.author_id, cf.author_id)
                WHEN mr.target_type = 'chat' THEN (
                    CASE WHEN conv.user_low_id = mr.reporter_id THEN conv.user_high_id ELSE conv.user_low_id END
                )
                ELSE NULL
            END AS reported_user_id,
            CASE
                WHEN mr.target_type = 'user' THEN target_u.handle
                WHEN mr.target_type = 'post' THEN (
                    CASE
                        WHEN p.id IS NOT NULL AND p.is_anon THEN NULL
                        WHEN cf.id IS NOT NULL AND cf_author.anonymous_confession_mode THEN NULL
                        ELSE COALESCE(p_author.handle, cf_author.handle)
                    END
                )
                WHEN mr.target_type = 'chat' THEN chat_peer.handle
                ELSE NULL
            END AS reported_user_handle,
            CASE
                WHEN mr.target_type = 'post' THEN COALESCE(
                    NULLIF(p.title, ''),
                    LEFT(p.body, 140),
                    '#' || cf.number::text || ' · ' || LEFT(COALESCE(NULLIF(TRIM(cf.confession_title), ''), cf.body), 120)
                )
                ELSE NULL
            END AS target_preview,
            mr.reason,
            mr.details,
            mr.status,
            mr.resolution_note,
            mr.resolved_at,
            mr.created_at
        FROM moderation_reports mr
        JOIN users rep ON rep.id = mr.reporter_id
        LEFT JOIN users target_u ON mr.target_type = 'user' AND target_u.id = mr.target_id
        LEFT JOIN posts p ON mr.target_type = 'post' AND p.id = mr.target_id
        LEFT JOIN users p_author ON p_author.id = p.author_id
        LEFT JOIN confessions cf ON mr.target_type = 'post' AND cf.id = mr.target_id
        LEFT JOIN users cf_author ON cf_author.id = cf.author_id
        LEFT JOIN conversations conv ON mr.target_type = 'chat' AND conv.id = mr.target_id
        LEFT JOIN users chat_peer ON chat_peer.id = (
            CASE WHEN conv.user_low_id = mr.reporter_id THEN conv.user_high_id ELSE conv.user_low_id END
        )
        WHERE ($1 = 'all' OR mr.status = $1)
          AND ($2 = 'all' OR mr.target_type = $2)
          AND (NOT $3 OR (mr.created_at, mr.id) < ($4, $5))
        ORDER BY mr.created_at DESC, mr.id DESC
        LIMIT $6
        "#,
    )
    .bind(status_filter)
    .bind(type_filter)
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
                created_at: last.created_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    Ok(Json(PaginatedResponse {
        items: trimmed.into_iter().map(Into::into).collect(),
        next_cursor,
    }))
}

#[derive(Debug, Deserialize)]
struct UpdateReportRequest {
    status: String,
    #[serde(default)]
    resolution_note: Option<String>,
}

#[derive(Debug, Serialize)]
struct UpdateReportResponse {
    id: Uuid,
    status: String,
    resolution_note: Option<String>,
    resolved_at: Option<DateTime<Utc>>,
}

async fn update_report(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(report_id): Path<Uuid>,
    Json(req): Json<UpdateReportRequest>,
) -> AppResult<Json<UpdateReportResponse>> {
    let status = match req.status.as_str() {
        "pending" | "resolved" | "dismissed" => req.status.as_str(),
        _ => {
            return Err(AppError::validation_field(
                "status",
                "status must be pending, resolved, or dismissed.",
            ))
        }
    };
    let note = req
        .resolution_note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let resolved_at = if status == "pending" {
        None
    } else {
        Some(Utc::now())
    };
    let resolved_by = if status == "pending" {
        None
    } else {
        Some(admin.admin_id)
    };

    let updated: Option<(Uuid, String, Option<String>, Option<DateTime<Utc>>)> = sqlx::query_as(
        r#"
        UPDATE moderation_reports
        SET status = $2,
            resolution_note = COALESCE($3, resolution_note),
            resolved_by_admin_id = $4,
            resolved_at = $5
        WHERE id = $1
        RETURNING id, status, resolution_note, resolved_at
        "#,
    )
    .bind(report_id)
    .bind(status)
    .bind(&note)
    .bind(resolved_by)
    .bind(resolved_at)
    .fetch_optional(&state.db)
    .await?;

    let Some((id, status, resolution_note, resolved_at)) = updated else {
        return Err(AppError::NotFound("Report not found.".to_string()));
    };

    record_audit_log(
        &state.db,
        admin.admin_id,
        "report.update",
        "moderation_report",
        &report_id.to_string(),
        json!({ "status": status }),
    )
    .await;

    Ok(Json(UpdateReportResponse {
        id,
        status,
        resolution_note,
        resolved_at,
    }))
}

#[derive(Debug, Deserialize)]
struct ListTicketsQuery {
    #[serde(default = "default_open")]
    status: String,
    cursor: Option<String>,
    limit: Option<i64>,
}

fn default_open() -> String {
    "open".to_string()
}

#[derive(Debug, FromRow)]
struct SupportTicketRow {
    id: Uuid,
    ticket_code: String,
    user_id: Uuid,
    user_handle: Option<String>,
    message: String,
    status: String,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct SupportTicketDto {
    pub id: Uuid,
    pub ticket_code: String,
    pub user_id: Uuid,
    pub user_handle: String,
    pub message: String,
    pub status: String,
    pub created_at: DateTime<Utc>,
}

async fn list_support_tickets(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<ListTicketsQuery>,
) -> AppResult<Json<PaginatedResponse<SupportTicketDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let status_filter = match q.status.as_str() {
        "open" | "in_progress" | "resolved" | "all" => q.status.as_str(),
        _ => "open",
    };

    let rows: Vec<SupportTicketRow> = sqlx::query_as(
        r#"
        SELECT
            st.id, st.ticket_code, st.user_id, u.handle AS user_handle,
            st.message, st.status, st.created_at
        FROM support_tickets st
        JOIN users u ON u.id = st.user_id
        WHERE ($1 = 'all' OR st.status = $1)
          AND (NOT $2 OR (st.created_at, st.id) < ($3, $4))
        ORDER BY st.created_at DESC, st.id DESC
        LIMIT $5
        "#,
    )
    .bind(status_filter)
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
                created_at: last.created_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    let items = trimmed
        .into_iter()
        .map(|t| SupportTicketDto {
            id: t.id,
            ticket_code: t.ticket_code,
            user_id: t.user_id,
            user_handle: format_at_handle(t.user_handle.as_deref()),
            message: t.message,
            status: t.status,
            created_at: t.created_at,
        })
        .collect();

    Ok(Json(PaginatedResponse { items, next_cursor }))
}

#[derive(Debug, Deserialize)]
struct UpdateTicketRequest {
    status: String,
}

#[derive(Debug, Serialize)]
struct UpdateTicketResponse {
    id: Uuid,
    status: String,
}

async fn update_support_ticket(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(ticket_id): Path<Uuid>,
    Json(req): Json<UpdateTicketRequest>,
) -> AppResult<Json<UpdateTicketResponse>> {
    let status = match req.status.as_str() {
        "open" | "in_progress" | "resolved" => req.status.as_str(),
        _ => {
            return Err(AppError::validation_field(
                "status",
                "status must be open, in_progress, or resolved.",
            ))
        }
    };

    let result = sqlx::query("UPDATE support_tickets SET status = $2 WHERE id = $1")
        .bind(ticket_id)
        .bind(status)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Support ticket not found.".to_string()));
    }

    record_audit_log(
        &state.db,
        admin.admin_id,
        "support_ticket.update",
        "support_ticket",
        &ticket_id.to_string(),
        json!({ "status": status }),
    )
    .await;

    Ok(Json(UpdateTicketResponse {
        id: ticket_id,
        status: status.to_string(),
    }))
}

#[derive(Debug, Deserialize)]
struct AuditLogsQuery {
    cursor: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, FromRow, Serialize)]
pub struct AuditLogDto {
    pub id: Uuid,
    pub admin_id: Option<Uuid>,
    pub admin_email: Option<String>,
    pub action: String,
    pub target_type: String,
    pub target_id: String,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
}

async fn list_audit_logs(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<AuditLogsQuery>,
) -> AppResult<Json<PaginatedResponse<AuditLogDto>>> {
    let limit = clamp_limit(q.limit, 30, 100);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<AuditLogDto> = sqlx::query_as(
        r#"
        SELECT
            l.id, l.admin_id, a.email AS admin_email,
            l.action, l.target_type, l.target_id, l.metadata, l.created_at
        FROM admin_audit_logs l
        LEFT JOIN admins a ON a.id = l.admin_id
        WHERE (NOT $1 OR (l.created_at, l.id) < ($2, $3))
        ORDER BY l.created_at DESC, l.id DESC
        LIMIT $4
        "#,
    )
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
                created_at: last.created_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    Ok(Json(PaginatedResponse {
        items: trimmed,
        next_cursor,
    }))
}

fn spawn_media_object_cleanup(state: &AppState, r2_keys: Vec<String>) {
    if r2_keys.is_empty() {
        return;
    }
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
