use std::collections::HashMap;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::{anti_doxx::validate_no_doxx, auth::AuthUser},
    modules::notifications::enqueue_admin_alert,
    pagination::{clamp_limit, Cursor, PaginatedResponse, RankedCursor},
    realtime::events::ServerEvent,
    state::AppState,
    utils::{compute_hot_score, format_at_handle, format_duration_label, format_expires_in, format_time_ago},
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/feed", get(get_feed))
        .route("/feed/search", get(search_feed))
        .route("/search/discovery", get(get_search_discovery))
        .route("/posts", post(create_post))
        .route("/posts/{post_id}/vote", post(vote_post))
        .route(
            "/posts/{post_id}/bookmark",
            post(add_bookmark).delete(remove_bookmark),
        )
        .route("/posts/{post_id}/poll/vote", post(vote_poll))
        .route("/posts/{post_id}/report", post(report_post))
        .route(
            "/users/me/recent-searches",
            get(get_recent_searches)
                .post(add_recent_search)
                .delete(delete_recent_searches),
        )
}

#[derive(Debug, Clone, Serialize)]
pub struct PollOptionDto {
    pub id: Uuid,
    pub text: String,
    pub votes: i32,
}

#[derive(Debug, Clone, Serialize)]
pub struct PollSummaryDto {
    pub id: Uuid,
    pub question: Option<String>,
    pub options: Vec<PollOptionDto>,
    pub expires_at: Option<String>,
    pub user_voted_option_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FeedPostDto {
    pub id: Uuid,
    pub kind: String,
    pub author_handle: String,
    pub author_badge: Option<String>,
    pub gender_label: Option<String>,
    pub time_ago: String,
    pub title: String,
    pub body: String,
    pub score: i32,
    pub user_vote: &'static str,
    pub comment_count: i32,
    pub is_bookmarked: bool,
    pub image_url: Option<String>,
    pub image_urls: Vec<String>,
    pub location_label: Option<String>,
    pub audience: String,
    pub is_anon: bool,
    pub clues: Vec<String>,
    pub guesses_remaining: i32,
    pub guess_count: i32,
    pub target_confession_id: Option<Uuid>,
    pub audio_media_id: Option<String>,
    pub audio_url: Option<String>,
    pub voice_mask: Option<String>,
    pub audio_duration_label: Option<String>,
    pub waveform_bars: Vec<f64>,
    pub expires_in_label: Option<String>,
    pub tags: Vec<String>,
    pub category: String,
    pub poll: Option<PollSummaryDto>,
}

#[derive(Debug, Clone, FromRow)]
pub struct FeedPostRow {
    pub id: Uuid,
    pub kind: String,
    pub category: String,
    pub audience: String,
    pub is_anon: bool,
    pub title: String,
    pub body: String,
    pub location_label: Option<String>,
    pub tags: Vec<String>,
    pub image_urls: Vec<String>,
    pub audio_media_id: Option<String>,
    pub audio_url: Option<String>,
    pub voice_mask: Option<String>,
    pub audio_duration_label: Option<String>,
    pub waveform_bars: Vec<f64>,
    pub target_confession_id: Option<Uuid>,
    pub clues: Vec<String>,
    pub poll_id: Option<Uuid>,
    pub poll_question: Option<String>,
    pub poll_expires_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub score: i32,
    pub comment_count: i32,
    pub hot_score: f64,
    pub created_at: DateTime<Utc>,
    pub author_handle: Option<String>,
    pub author_is_nitw: bool,
    pub author_gender_label: String,
    pub user_vote_dir: i16,
    pub is_bookmarked: bool,
    pub guess_count: Option<i32>,
}

#[derive(Debug, FromRow)]
struct PollOptionRow {
    id: Uuid,
    post_id: Uuid,
    option_text: String,
    votes_count: i32,
}

#[derive(Debug, FromRow)]
struct PollUserVoteRow {
    post_id: Uuid,
    option_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct CachedFeedPage {
    pub trending_headline: String,
    pub rows: Vec<FeedPostRow>,
    pub poll_options: HashMap<Uuid, Vec<PollOptionDto>>,
}

const FEED_CACHE_FETCH_LIMIT: i64 = 31;

fn map_feed_post_row(
    r: &FeedPostRow,
    user_vote_dir: i16,
    is_bookmarked: bool,
    poll_options: Option<Vec<PollOptionDto>>,
    user_voted_option_id: Option<Uuid>,
) -> FeedPostDto {
    let author_handle = if r.is_anon {
        "@anonymous".to_string()
    } else {
        format_at_handle(r.author_handle.as_deref())
    };
    let author_badge = if r.is_anon {
        None
    } else if r.author_is_nitw {
        Some("Verified".to_string())
    } else {
        None
    };
    let gender_label = if matches!(
        r.author_gender_label.as_str(),
        "Not found" | "Not set" | "Not shared by Google" | "Unavailable"
    ) {
        None
    } else {
        Some(r.author_gender_label.clone())
    };
    let user_vote = match user_vote_dir {
        1 => "up",
        -1 => "down",
        _ => "none",
    };
    let image_url = r.image_urls.first().cloned();
    let poll = r.poll_id.map(|pid| PollSummaryDto {
        id: pid,
        question: r.poll_question.clone(),
        options: poll_options.unwrap_or_default(),
        expires_at: r.poll_expires_at.map(|d| d.to_rfc3339()),
        user_voted_option_id,
    });
    let guesses = r.guess_count.unwrap_or(0);

    FeedPostDto {
        id: r.id,
        kind: r.kind.clone(),
        author_handle,
        author_badge,
        gender_label,
        time_ago: format_time_ago(r.created_at),
        title: r.title.clone(),
        body: r.body.clone(),
        score: r.score,
        user_vote,
        comment_count: r.comment_count,
        is_bookmarked,
        image_url,
        image_urls: r.image_urls.clone(),
        location_label: r.location_label.clone(),
        audience: r.audience.clone(),
        is_anon: r.is_anon,
        clues: r.clues.clone(),
        guesses_remaining: guesses,
        guess_count: guesses,
        target_confession_id: r.target_confession_id,
        audio_media_id: r.audio_media_id.clone(),
        audio_url: r.audio_url.clone(),
        voice_mask: r.voice_mask.clone(),
        audio_duration_label: r.audio_duration_label.clone(),
        waveform_bars: r.waveform_bars.clone(),
        expires_in_label: format_expires_in(r.expires_at),
        tags: r.tags.clone(),
        category: r.category.clone(),
        poll,
    }
}

pub async fn hydrate_feed_posts(
    db: &PgPool,
    user_id: Uuid,
    rows: Vec<FeedPostRow>,
) -> AppResult<Vec<FeedPostDto>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }

    let poll_post_ids: Vec<Uuid> = rows
        .iter()
        .filter(|r| r.poll_id.is_some())
        .map(|r| r.id)
        .collect();

    let mut options_by_post = fetch_poll_options_map(db, &poll_post_ids).await?;
    let mut user_vote_by_post: HashMap<Uuid, Uuid> = HashMap::new();

    if !poll_post_ids.is_empty() {
        let vote_rows: Vec<PollUserVoteRow> = sqlx::query_as(
            "SELECT post_id, option_id FROM poll_votes WHERE post_id = ANY($1) AND user_id = $2",
        )
        .bind(&poll_post_ids)
        .bind(user_id)
        .fetch_all(db)
        .await?;

        for v in vote_rows {
            user_vote_by_post.insert(v.post_id, v.option_id);
        }
    }

    let items = rows
        .iter()
        .map(|r| {
            let poll_opts = r
                .poll_id
                .map(|_| options_by_post.remove(&r.id).unwrap_or_default());
            map_feed_post_row(
                r,
                r.user_vote_dir,
                r.is_bookmarked,
                poll_opts,
                user_vote_by_post.get(&r.id).copied(),
            )
        })
        .collect();

    Ok(items)
}

async fn fetch_poll_options_map(
    db: &PgPool,
    poll_post_ids: &[Uuid],
) -> AppResult<HashMap<Uuid, Vec<PollOptionDto>>> {
    let mut options_by_post: HashMap<Uuid, Vec<PollOptionDto>> = HashMap::new();
    if poll_post_ids.is_empty() {
        return Ok(options_by_post);
    }

    let opt_rows: Vec<PollOptionRow> = sqlx::query_as(
        r#"
        SELECT id, post_id, option_text, votes_count
        FROM poll_options
        WHERE post_id = ANY($1)
        ORDER BY position ASC
        "#,
    )
    .bind(poll_post_ids)
    .fetch_all(db)
    .await?;

    for o in opt_rows {
        options_by_post.entry(o.post_id).or_default().push(PollOptionDto {
            id: o.id,
            text: o.option_text,
            votes: o.votes_count,
        });
    }

    Ok(options_by_post)
}

#[derive(Debug, Deserialize)]
struct FeedQuery {
    #[serde(default = "default_hot")]
    filter: String,
    cursor: Option<String>,
    limit: Option<i64>,
}

fn default_hot() -> String {
    "hot".to_string()
}

#[derive(Debug, Serialize)]
struct FeedListResponse {
    trending_headline: String,
    items: Vec<FeedPostDto>,
    next_cursor: Option<String>,
}

#[derive(Debug, FromRow)]
struct UserOverlayRow {
    post_id: Uuid,
    vote_dir: i16,
    is_bookmarked: bool,
    is_hidden: bool,
    poll_option_id: Option<Uuid>,
}

fn normalize_filter_key(raw: &str) -> &'static str {
    match raw {
        "hot" => "hot",
        "top" => "top",
        "confessions" => "confessions",
        "movies" => "movies",
        "whisper" => "whisper",
        _ => "fresh",
    }
}

fn encode_feed_cursor(filter_key: &str, last: &FeedPostRow) -> String {
    match filter_key {
        "hot" => RankedCursor {
            rank: last.hot_score,
            created_at: last.created_at,
            id: last.id,
        }
        .encode(),
        "top" => RankedCursor {
            rank: last.score as f64,
            created_at: last.created_at,
            id: last.id,
        }
        .encode(),
        _ => Cursor {
            created_at: last.created_at,
            id: last.id,
        }
        .encode(),
    }
}

async fn fetch_cached_feed_page(db: &PgPool, filter_key: &str) -> AppResult<CachedFeedPage> {
    let rows: Vec<FeedPostRow> = match filter_key {
        "hot" => {
            sqlx::query_as(
                r#"
                SELECT
                    p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
                    p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                    p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
                    p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
                    p.score, p.comment_count, p.hot_score, p.created_at,
                    u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                    u.gender_label AS author_gender_label,
                    0::smallint AS user_vote_dir,
                    FALSE AS is_bookmarked,
                    cf.guess_count AS guess_count
                FROM posts p
                JOIN users u ON u.id = p.author_id
                LEFT JOIN confessions cf ON cf.id = p.target_confession_id
                WHERE NOT p.is_hidden
                  AND (p.expires_at IS NULL OR p.expires_at > NOW())
                ORDER BY p.hot_score DESC, p.created_at DESC, p.id DESC
                LIMIT $1
                "#,
            )
            .bind(FEED_CACHE_FETCH_LIMIT)
            .fetch_all(db)
            .await?
        }
        "top" => {
            sqlx::query_as(
                r#"
                SELECT
                    p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
                    p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                    p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
                    p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
                    p.score, p.comment_count, p.hot_score, p.created_at,
                    u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                    u.gender_label AS author_gender_label,
                    0::smallint AS user_vote_dir,
                    FALSE AS is_bookmarked,
                    cf.guess_count AS guess_count
                FROM posts p
                JOIN users u ON u.id = p.author_id
                LEFT JOIN confessions cf ON cf.id = p.target_confession_id
                WHERE NOT p.is_hidden
                  AND (p.expires_at IS NULL OR p.expires_at > NOW())
                ORDER BY p.score DESC, p.created_at DESC, p.id DESC
                LIMIT $1
                "#,
            )
            .bind(FEED_CACHE_FETCH_LIMIT)
            .fetch_all(db)
            .await?
        }
        other => {
            sqlx::query_as(
                r#"
                SELECT
                    p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
                    p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                    p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
                    p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
                    p.score, p.comment_count, p.hot_score, p.created_at,
                    u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                    u.gender_label AS author_gender_label,
                    0::smallint AS user_vote_dir,
                    FALSE AS is_bookmarked,
                    cf.guess_count AS guess_count
                FROM posts p
                JOIN users u ON u.id = p.author_id
                LEFT JOIN confessions cf ON cf.id = p.target_confession_id
                WHERE NOT p.is_hidden
                  AND (p.expires_at IS NULL OR p.expires_at > NOW())
                  AND (
                      $1 = 'fresh'
                      OR ($1 = 'confessions' AND (p.kind = 'guessWho' OR p.category = 'confessions'))
                      OR ($1 = 'movies' AND (p.category = 'movies' OR '#Movies' = ANY(p.tags) OR '#Cinema' = ANY(p.tags)))
                      OR ($1 = 'whisper' AND (p.kind IN ('whisperAudio', 'autoPurge') OR p.category = 'whisper'))
                  )
                ORDER BY p.created_at DESC, p.id DESC
                LIMIT $2
                "#,
            )
            .bind(other)
            .bind(FEED_CACHE_FETCH_LIMIT)
            .fetch_all(db)
            .await?
        }
    };

    let poll_post_ids: Vec<Uuid> = rows
        .iter()
        .filter(|r| r.poll_id.is_some())
        .map(|r| r.id)
        .collect();
    let (poll_options, trending_headline) = tokio::try_join!(
        fetch_poll_options_map(db, &poll_post_ids),
        compute_trending_headline(db)
    )?;

    Ok(CachedFeedPage {
        trending_headline,
        rows,
        poll_options,
    })
}

async fn fetch_user_feed_overlays(
    db: &PgPool,
    user_id: Uuid,
    post_ids: &[Uuid],
) -> AppResult<HashMap<Uuid, UserOverlayRow>> {
    if post_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let overlay_rows: Vec<UserOverlayRow> = sqlx::query_as(
        r#"
        SELECT
            p_id AS post_id,
            COALESCE(pv.direction, 0)::smallint AS vote_dir,
            COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
            COALESCE(pus.is_hidden, FALSE) AS is_hidden,
            plv.option_id AS poll_option_id
        FROM UNNEST($2::uuid[]) AS p_id
        LEFT JOIN post_votes pv ON pv.post_id = p_id AND pv.user_id = $1
        LEFT JOIN post_user_states pus ON pus.post_id = p_id AND pus.user_id = $1
        LEFT JOIN poll_votes plv ON plv.post_id = p_id AND plv.user_id = $1
        WHERE pv.post_id IS NOT NULL
           OR pus.post_id IS NOT NULL
           OR plv.post_id IS NOT NULL
        "#,
    )
    .bind(user_id)
    .bind(post_ids)
    .fetch_all(db)
    .await?;

    Ok(overlay_rows.into_iter().map(|r| (r.post_id, r)).collect())
}

async fn build_cached_feed_response(
    db: &PgPool,
    user_id: Uuid,
    filter_key: &str,
    limit: i64,
    cached: &CachedFeedPage,
) -> AppResult<Option<FeedListResponse>> {
    let now = Utc::now();
    let active_rows: Vec<&FeedPostRow> = cached
        .rows
        .iter()
        .filter(|r| r.expires_at.map_or(true, |exp| exp > now))
        .collect();

    if active_rows.is_empty() {
        return Ok(Some(FeedListResponse {
            trending_headline: cached.trending_headline.clone(),
            items: Vec::new(),
            next_cursor: None,
        }));
    }

    let post_ids: Vec<Uuid> = active_rows.iter().map(|r| r.id).collect();
    let overlays = fetch_user_feed_overlays(db, user_id, &post_ids).await?;

    let mut visible: Vec<&FeedPostRow> = active_rows
        .into_iter()
        .filter(|r| !overlays.get(&r.id).is_some_and(|o| o.is_hidden))
        .take(limit as usize + 1)
        .collect();

    if visible.len() <= limit as usize && cached.rows.len() as i64 >= FEED_CACHE_FETCH_LIMIT {
        return Ok(None);
    }

    let has_more = visible.len() as i64 > limit;
    if has_more {
        visible.truncate(limit as usize);
    }

    let next_cursor = if has_more {
        visible.last().map(|last| encode_feed_cursor(filter_key, last))
    } else {
        None
    };

    let items = visible
        .into_iter()
        .map(|r| {
            let ov = overlays.get(&r.id);
            let vote_dir = ov.map_or(0, |o| o.vote_dir);
            let is_bookmarked = ov.is_some_and(|o| o.is_bookmarked);
            let user_poll_opt = ov.and_then(|o| o.poll_option_id);
            let poll_opts = r
                .poll_id
                .map(|_| cached.poll_options.get(&r.id).cloned().unwrap_or_default());
            map_feed_post_row(r, vote_dir, is_bookmarked, poll_opts, user_poll_opt)
        })
        .collect();

    Ok(Some(FeedListResponse {
        trending_headline: cached.trending_headline.clone(),
        items,
        next_cursor,
    }))
}

async fn get_feed(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<FeedQuery>,
) -> AppResult<Json<FeedListResponse>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let filter_key = normalize_filter_key(&q.filter);

    if q.cursor.is_none() && limit <= 20 {
        let cached = state
            .hot_cache
            .feed_slot(filter_key)
            .get_or_load(|| fetch_cached_feed_page(&state.db, filter_key))
            .await?;
        if let Some(resp) =
            build_cached_feed_response(&state.db, auth.user_id, filter_key, limit, &cached).await?
        {
            return Ok(Json(resp));
        }
    }

    let fetch_limit = limit + 1;

    let rows: Vec<FeedPostRow> = match q.filter.as_str() {
        "hot" => {
            let cur = q.cursor.as_deref().map(RankedCursor::decode).transpose()?;
            let (has_cur, c_rank, c_ts, c_id) = match cur {
                Some(c) => (true, c.rank, c.created_at, c.id),
                None => (false, 0.0, Utc::now(), Uuid::nil()),
            };
            sqlx::query_as(
                r#"
                SELECT
                    p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
                    p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                    p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
                    p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
                    p.score, p.comment_count, p.hot_score, p.created_at,
                    u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                    u.gender_label AS author_gender_label,
                    COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
                    COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
                    cf.guess_count AS guess_count
                FROM posts p
                JOIN users u ON u.id = p.author_id
                LEFT JOIN post_votes pv ON pv.post_id = p.id AND pv.user_id = $1
                LEFT JOIN post_user_states pus ON pus.post_id = p.id AND pus.user_id = $1
                LEFT JOIN confessions cf ON cf.id = p.target_confession_id
                WHERE NOT p.is_hidden
                  AND (p.expires_at IS NULL OR p.expires_at > NOW())
                  AND COALESCE(pus.is_hidden, FALSE) = FALSE
                  AND (
                      NOT $2
                      OR (p.hot_score, p.created_at, p.id) < ($3, $4, $5)
                  )
                ORDER BY p.hot_score DESC, p.created_at DESC, p.id DESC
                LIMIT $6
                "#,
            )
            .bind(auth.user_id)
            .bind(has_cur)
            .bind(c_rank)
            .bind(c_ts)
            .bind(c_id)
            .bind(fetch_limit)
            .fetch_all(&state.db)
            .await?
        }
        "top" => {
            let cur = q.cursor.as_deref().map(RankedCursor::decode).transpose()?;
            let (has_cur, c_score, c_ts, c_id) = match cur {
                Some(c) => (true, c.rank as i32, c.created_at, c.id),
                None => (false, 0_i32, Utc::now(), Uuid::nil()),
            };
            sqlx::query_as(
                r#"
                SELECT
                    p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
                    p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                    p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
                    p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
                    p.score, p.comment_count, p.hot_score, p.created_at,
                    u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                    u.gender_label AS author_gender_label,
                    COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
                    COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
                    cf.guess_count AS guess_count
                FROM posts p
                JOIN users u ON u.id = p.author_id
                LEFT JOIN post_votes pv ON pv.post_id = p.id AND pv.user_id = $1
                LEFT JOIN post_user_states pus ON pus.post_id = p.id AND pus.user_id = $1
                LEFT JOIN confessions cf ON cf.id = p.target_confession_id
                WHERE NOT p.is_hidden
                  AND (p.expires_at IS NULL OR p.expires_at > NOW())
                  AND COALESCE(pus.is_hidden, FALSE) = FALSE
                  AND (
                      NOT $2
                      OR (p.score, p.created_at, p.id) < ($3, $4, $5)
                  )
                ORDER BY p.score DESC, p.created_at DESC, p.id DESC
                LIMIT $6
                "#,
            )
            .bind(auth.user_id)
            .bind(has_cur)
            .bind(c_score)
            .bind(c_ts)
            .bind(c_id)
            .bind(fetch_limit)
            .fetch_all(&state.db)
            .await?
        }
        other => {
            let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
            let (has_cur, c_ts, c_id) = match cur {
                Some(c) => (true, c.created_at, c.id),
                None => (false, Utc::now(), Uuid::nil()),
            };
            let filter_mode = match other {
                "confessions" | "movies" | "whisper" => other,
                _ => "fresh",
            };
            sqlx::query_as(
                r#"
                SELECT
                    p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
                    p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                    p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
                    p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
                    p.score, p.comment_count, p.hot_score, p.created_at,
                    u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                    u.gender_label AS author_gender_label,
                    COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
                    COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
                    cf.guess_count AS guess_count
                FROM posts p
                JOIN users u ON u.id = p.author_id
                LEFT JOIN post_votes pv ON pv.post_id = p.id AND pv.user_id = $1
                LEFT JOIN post_user_states pus ON pus.post_id = p.id AND pus.user_id = $1
                LEFT JOIN confessions cf ON cf.id = p.target_confession_id
                WHERE NOT p.is_hidden
                  AND (p.expires_at IS NULL OR p.expires_at > NOW())
                  AND COALESCE(pus.is_hidden, FALSE) = FALSE
                  AND (
                      $2 = 'fresh'
                      OR ($2 = 'confessions' AND (p.kind = 'guessWho' OR p.category = 'confessions'))
                      OR ($2 = 'movies' AND (p.category = 'movies' OR '#Movies' = ANY(p.tags) OR '#Cinema' = ANY(p.tags)))
                      OR ($2 = 'whisper' AND (p.kind IN ('whisperAudio', 'autoPurge') OR p.category = 'whisper'))
                  )
                  AND (
                      NOT $3
                      OR (p.created_at, p.id) < ($4, $5)
                  )
                ORDER BY p.created_at DESC, p.id DESC
                LIMIT $6
                "#,
            )
            .bind(auth.user_id)
            .bind(filter_mode)
            .bind(has_cur)
            .bind(c_ts)
            .bind(c_id)
            .bind(fetch_limit)
            .fetch_all(&state.db)
            .await?
        }
    };

    let has_more = rows.len() as i64 > limit;
    let mut trimmed = rows;
    if has_more {
        trimmed.truncate(limit as usize);
    }

    let next_cursor = if has_more {
        trimmed.last().map(|last| encode_feed_cursor(filter_key, last))
    } else {
        None
    };

    let trending_headline = compute_trending_headline(&state.db).await?;
    let items = hydrate_feed_posts(&state.db, auth.user_id, trimmed).await?;

    Ok(Json(FeedListResponse {
        trending_headline,
        items,
        next_cursor,
    }))
}

#[derive(Debug, Deserialize)]
struct CreatePollInput {
    options: Vec<String>,
    #[serde(default = "default_poll_hours")]
    duration_hours: i64,
    question: Option<String>,
}

fn default_poll_hours() -> i64 {
    24
}

#[derive(Debug, Deserialize)]
struct CreatePostRequest {
    title: String,
    body: String,
    #[serde(default = "default_kind")]
    kind: String,
    #[serde(default = "default_audience")]
    audience: String,
    #[serde(default)]
    is_anon: bool,
    location_label: Option<String>,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    image_media_ids: Vec<String>,
    audio_media_id: Option<String>,
    voice_mask: Option<String>,
    poll: Option<CreatePollInput>,
    expires_in_hours: Option<i64>,
}

fn default_kind() -> String {
    "standard".to_string()
}

fn default_audience() -> String {
    "campus".to_string()
}

async fn create_post(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<CreatePostRequest>,
) -> AppResult<(StatusCode, Json<FeedPostDto>)> {
    let title = req.title.trim();
    let body = req.body.trim();
    if title.is_empty() && body.is_empty() {
        return Err(AppError::validation("Post title or body cannot be empty."));
    }

    if req.is_anon || req.kind == "whisperAudio" || req.kind == "autoPurge" || req.kind == "guessWho"
    {
        validate_no_doxx(title, Some("title"))?;
        validate_no_doxx(body, Some("body"))?;
    }

    let kind = match req.kind.as_str() {
        "standard" | "guessWho" | "whisperAudio" | "autoPurge" => req.kind.as_str(),
        _ => return Err(AppError::validation_field("kind", "Invalid post kind.")),
    };

    let audience = match req.audience.as_str() {
        "campus" | "friends" | "hostel_18k" => req.audience.as_str(),
        _ => "campus",
    };

    if req.image_media_ids.len() > 4 {
        return Err(AppError::validation_field(
            "image_media_ids",
            "Maximum 4 images allowed per post.",
        ));
    }

    let mut tx = state.db.begin().await?;

    let mut image_urls: Vec<String> = Vec::new();
    if !req.image_media_ids.is_empty() {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT id, public_url FROM media_assets WHERE id = ANY($1) AND user_id = $2",
        )
        .bind(&req.image_media_ids)
        .bind(auth.user_id)
        .fetch_all(&mut *tx)
        .await?;

        let map: HashMap<String, String> = rows.into_iter().collect();
        for mid in &req.image_media_ids {
            let url = map.get(mid).ok_or_else(|| {
                AppError::validation_field("image_media_ids", format!("Unknown media_id: {mid}"))
            })?;
            image_urls.push(url.clone());
        }

        sqlx::query("UPDATE media_assets SET attached_at = NOW() WHERE id = ANY($1) AND user_id = $2")
            .bind(&req.image_media_ids)
            .bind(auth.user_id)
            .execute(&mut *tx)
            .await?;
    }

    let mut audio_url: Option<String> = None;
    let mut voice_mask = req.voice_mask.clone();
    let mut audio_duration_label: Option<String> = None;
    let mut waveform_bars: Vec<f64> = Vec::new();

    if let Some(ref audio_id) = req.audio_media_id {
        let row: Option<(String, Option<i32>, Option<String>, Option<Vec<f64>>)> =
            sqlx::query_as(
                r#"
                SELECT public_url, duration_seconds, voice_mask, waveform_bars
                FROM media_assets
                WHERE id = $1 AND user_id = $2 AND purpose = 'whisper_audio'
                "#,
            )
            .bind(audio_id)
            .bind(auth.user_id)
            .fetch_optional(&mut *tx)
            .await?;

        let Some((url, dur, mask, bars)) = row else {
            return Err(AppError::validation_field(
                "audio_media_id",
                "Whisper audio asset not found.",
            ));
        };
        audio_url = Some(url);
        if voice_mask.is_none() {
            voice_mask = mask;
        }
        audio_duration_label = dur.map(format_duration_label);
        waveform_bars = bars.unwrap_or_default();

        sqlx::query("UPDATE media_assets SET attached_at = NOW() WHERE id = $1")
            .bind(audio_id)
            .execute(&mut *tx)
            .await?;
    }

    let tags: Vec<String> = req
        .tags
        .into_iter()
        .map(|t| {
            let trimmed = t.trim();
            if trimmed.starts_with('#') {
                trimmed.to_string()
            } else {
                format!("#{trimmed}")
            }
        })
        .filter(|t| t.len() > 1)
        .take(8)
        .collect();

    let category = if kind == "whisperAudio" || kind == "autoPurge" {
        "whisper"
    } else if kind == "guessWho" {
        "confessions"
    } else if tags
        .iter()
        .any(|t| t.eq_ignore_ascii_case("#Movies") || t.eq_ignore_ascii_case("#Cinema"))
    {
        "movies"
    } else {
        "hot"
    };

    let now = Utc::now();
    let expires_at = req
        .expires_in_hours
        .map(|h| now + Duration::hours(h.clamp(1, 168)))
        .or_else(|| {
            if kind == "autoPurge" {
                Some(now + Duration::hours(4))
            } else {
                None
            }
        });

    let mut poll_id: Option<Uuid> = None;
    let mut poll_question: Option<String> = None;
    let mut poll_expires_at: Option<DateTime<Utc>> = None;
    let mut poll_options_clean: Vec<String> = Vec::new();

    if let Some(poll_in) = req.poll {
        let cleaned: Vec<String> = poll_in
            .options
            .into_iter()
            .map(|o| o.trim().to_string())
            .filter(|o| !o.is_empty())
            .take(6)
            .collect();
        if cleaned.len() >= 2 {
            poll_id = Some(Uuid::new_v4());
            poll_question = poll_in.question.map(|q| q.trim().to_string()).filter(|q| !q.is_empty());
            poll_expires_at = Some(now + Duration::hours(poll_in.duration_hours.clamp(1, 168)));
            poll_options_clean = cleaned;
        }
    }

    let hot_score = compute_hot_score(0, now);

    let post_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO posts (
            author_id, kind, category, audience, is_anon, title, body,
            location_label, tags, image_urls, audio_media_id, audio_url,
            voice_mask, audio_duration_label, waveform_bars,
            poll_id, poll_question, poll_expires_at, expires_at, hot_score, created_at
        )
        VALUES (
            $1, $2, $3, $4, $5, $6, $7,
            $8, $9, $10, $11, $12,
            $13, $14, $15,
            $16, $17, $18, $19, $20, $21
        )
        RETURNING id
        "#,
    )
    .bind(auth.user_id)
    .bind(kind)
    .bind(category)
    .bind(audience)
    .bind(req.is_anon)
    .bind(title)
    .bind(body)
    .bind(req.location_label.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(&tags)
    .bind(&image_urls)
    .bind(&req.audio_media_id)
    .bind(&audio_url)
    .bind(&voice_mask)
    .bind(&audio_duration_label)
    .bind(&waveform_bars)
    .bind(poll_id)
    .bind(&poll_question)
    .bind(poll_expires_at)
    .bind(expires_at)
    .bind(hot_score)
    .bind(now)
    .fetch_one(&mut *tx)
    .await?;

    for (idx, opt_text) in poll_options_clean.iter().enumerate() {
        sqlx::query(
            "INSERT INTO poll_options (post_id, option_text, position) VALUES ($1, $2, $3)",
        )
        .bind(post_id)
        .bind(opt_text)
        .bind(idx as i16)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    state.hot_cache.invalidate_feeds();
    state.hot_cache.invalidate_discovery();

    let row = fetch_single_post_row(&state.db, auth.user_id, post_id).await?;
    let mut items = hydrate_feed_posts(&state.db, auth.user_id, vec![row]).await?;
    let created = items
        .pop()
        .ok_or_else(|| AppError::Internal("Created post disappeared".to_string()))?;

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn fetch_single_post_row(
    db: &PgPool,
    user_id: Uuid,
    post_id: Uuid,
) -> AppResult<FeedPostRow> {
    sqlx::query_as(
        r#"
        SELECT
            p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
            p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
            p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
            p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
            p.score, p.comment_count, p.hot_score, p.created_at,
            u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
            u.gender_label AS author_gender_label,
            COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
            COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
            cf.guess_count AS guess_count
        FROM posts p
        JOIN users u ON u.id = p.author_id
        LEFT JOIN post_votes pv ON pv.post_id = p.id AND pv.user_id = $1
        LEFT JOIN post_user_states pus ON pus.post_id = p.id AND pus.user_id = $1
        LEFT JOIN confessions cf ON cf.id = p.target_confession_id
        WHERE p.id = $2
        "#,
    )
    .bind(user_id)
    .bind(post_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| AppError::NotFound("Post not found.".to_string()))
}

#[derive(Debug, Deserialize)]
struct VoteRequest {
    direction: String,
}

#[derive(Debug, Serialize)]
struct VoteResponse {
    post_id: Uuid,
    score: i32,
    user_vote: &'static str,
}

async fn vote_post(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
    Json(req): Json<VoteRequest>,
) -> AppResult<Json<VoteResponse>> {
    let dir_val: Option<i16> = match req.direction.as_str() {
        "up" => Some(1),
        "down" => Some(-1),
        "none" => None,
        _ => {
            return Err(AppError::validation_field(
                "direction",
                "direction must be up, down, or none.",
            ))
        }
    };

    let mut tx = state.db.begin().await?;

    let post_meta: Option<(DateTime<Utc>, i32)> =
        sqlx::query_as("SELECT created_at, comment_count FROM posts WHERE id = $1 AND NOT is_hidden FOR UPDATE")
            .bind(post_id)
            .fetch_optional(&mut *tx)
            .await?;

    let Some((created_at, comment_count)) = post_meta else {
        return Err(AppError::NotFound("Post not found.".to_string()));
    };

    if let Some(d) = dir_val {
        sqlx::query(
            r#"
            INSERT INTO post_votes (post_id, user_id, direction)
            VALUES ($1, $2, $3)
            ON CONFLICT (post_id, user_id) DO UPDATE SET direction = EXCLUDED.direction
            "#,
        )
        .bind(post_id)
        .bind(auth.user_id)
        .bind(d)
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query("DELETE FROM post_votes WHERE post_id = $1 AND user_id = $2")
            .bind(post_id)
            .bind(auth.user_id)
            .execute(&mut *tx)
            .await?;
    }

    let score: i32 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(direction), 0)::int FROM post_votes WHERE post_id = $1",
    )
    .bind(post_id)
    .fetch_one(&mut *tx)
    .await?;

    let hot_score = compute_hot_score(score, created_at);

    sqlx::query("UPDATE posts SET score = $2, hot_score = $3 WHERE id = $1")
        .bind(post_id)
        .bind(score)
        .bind(hot_score)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_feeds();

    state.ws_hub.broadcast(ServerEvent::new(
        "feed.post.metrics",
        json!({
            "post_id": post_id,
            "score": score,
            "comment_count": comment_count,
        }),
    ));

    let user_vote = match dir_val {
        Some(1) => "up",
        Some(-1) => "down",
        _ => "none",
    };

    Ok(Json(VoteResponse {
        post_id,
        score,
        user_vote,
    }))
}

#[derive(Debug, Serialize)]
struct BookmarkResponse {
    is_bookmarked: bool,
}

async fn add_bookmark(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
) -> AppResult<Json<BookmarkResponse>> {
    sqlx::query(
        r#"
        INSERT INTO post_user_states (post_id, user_id, is_bookmarked, updated_at)
        VALUES ($1, $2, TRUE, NOW())
        ON CONFLICT (post_id, user_id) DO UPDATE SET is_bookmarked = TRUE, updated_at = NOW()
        "#,
    )
    .bind(post_id)
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;

    Ok(Json(BookmarkResponse {
        is_bookmarked: true,
    }))
}

async fn remove_bookmark(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
) -> AppResult<Json<BookmarkResponse>> {
    sqlx::query(
        "UPDATE post_user_states SET is_bookmarked = FALSE, updated_at = NOW() WHERE post_id = $1 AND user_id = $2",
    )
    .bind(post_id)
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;

    Ok(Json(BookmarkResponse {
        is_bookmarked: false,
    }))
}

#[derive(Debug, Deserialize)]
struct PollVoteRequest {
    option_id: Uuid,
}

#[derive(Debug, Serialize)]
struct PollVoteResponse {
    poll: PollSummaryDto,
}

async fn vote_poll(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
    Json(req): Json<PollVoteRequest>,
) -> AppResult<Json<PollVoteResponse>> {
    let mut tx = state.db.begin().await?;

    let post_poll: Option<(Option<Uuid>, Option<String>, Option<DateTime<Utc>>)> = sqlx::query_as(
        "SELECT poll_id, poll_question, poll_expires_at FROM posts WHERE id = $1 AND NOT is_hidden",
    )
    .bind(post_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((Some(poll_id), poll_question, poll_expires_at)) = post_poll else {
        return Err(AppError::NotFound("Poll not found for this post.".to_string()));
    };

    if let Some(exp) = poll_expires_at {
        if Utc::now() > exp {
            return Err(AppError::validation("This poll has already ended."));
        }
    }

    let valid_opt: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM poll_options WHERE id = $1 AND post_id = $2)",
    )
    .bind(req.option_id)
    .bind(post_id)
    .fetch_one(&mut *tx)
    .await?;
    if !valid_opt {
        return Err(AppError::validation_field(
            "option_id",
            "Invalid poll option for this post.",
        ));
    }

    sqlx::query(
        r#"
        INSERT INTO poll_votes (post_id, user_id, option_id)
        VALUES ($1, $2, $3)
        ON CONFLICT (post_id, user_id) DO UPDATE SET option_id = EXCLUDED.option_id
        "#,
    )
    .bind(post_id)
    .bind(auth.user_id)
    .bind(req.option_id)
    .execute(&mut *tx)
    .await?;

    // Recompute exact vote counts per option from poll_votes
    sqlx::query(
        r#"
        UPDATE poll_options po
        SET votes_count = (
            SELECT COUNT(*)::int FROM poll_votes pv WHERE pv.option_id = po.id
        )
        WHERE po.post_id = $1
        "#,
    )
    .bind(post_id)
    .execute(&mut *tx)
    .await?;

    let opt_rows: Vec<PollOptionRow> = sqlx::query_as(
        "SELECT id, post_id, option_text, votes_count FROM poll_options WHERE post_id = $1 ORDER BY position ASC",
    )
    .bind(post_id)
    .fetch_all(&mut *tx)
    .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_feeds();

    Ok(Json(PollVoteResponse {
        poll: PollSummaryDto {
            id: poll_id,
            question: poll_question,
            options: opt_rows
                .into_iter()
                .map(|o| PollOptionDto {
                    id: o.id,
                    text: o.option_text,
                    votes: o.votes_count,
                })
                .collect(),
            expires_at: poll_expires_at.map(|d| d.to_rfc3339()),
            user_voted_option_id: Some(req.option_id),
        },
    }))
}

#[derive(Debug, Deserialize)]
struct ReportPostRequest {
    reason: String,
    #[serde(default)]
    details: Option<String>,
}

#[derive(Debug, Serialize)]
struct ReportResponse {
    reported: bool,
}

async fn report_post(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
    Json(req): Json<ReportPostRequest>,
) -> AppResult<Json<ReportResponse>> {
    let reason = match req.reason.as_str() {
        "harassment" | "doxxing" | "spam" | "other" => req.reason.as_str(),
        _ => {
            return Err(AppError::validation_field(
                "reason",
                "reason must be harassment, doxxing, spam, or other.",
            ))
        }
    };

    let post_exists: Option<String> =
        sqlx::query_scalar("SELECT title FROM posts WHERE id = $1")
            .bind(post_id)
            .fetch_optional(&state.db)
            .await?;

    let Some(post_title) = post_exists else {
        return Err(AppError::NotFound("Post not found.".to_string()));
    };

    sqlx::query(
        r#"
        INSERT INTO moderation_reports (target_type, target_id, reporter_id, reason, details)
        VALUES ('post', $1, $2, $3, $4)
        ON CONFLICT (target_type, target_id, reporter_id) WHERE target_type IN ('post', 'user')
        DO UPDATE SET reason = EXCLUDED.reason, details = EXCLUDED.details
        "#,
    )
    .bind(post_id)
    .bind(auth.user_id)
    .bind(reason)
    .bind(req.details.as_deref().map(str::trim))
    .execute(&state.db)
    .await?;

    let distinct_reports: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT reporter_id) FROM moderation_reports WHERE target_type = 'post' AND target_id = $1",
    )
    .bind(post_id)
    .fetch_one(&state.db)
    .await?;

    let mut auto_hidden = false;
    if distinct_reports >= 3 {
        sqlx::query("UPDATE posts SET is_hidden = TRUE WHERE id = $1")
            .bind(post_id)
            .execute(&state.db)
            .await?;
        auto_hidden = true;
        state.hot_cache.invalidate_feeds();
        state.hot_cache.invalidate_discovery();
    }

    let is_urgent = auto_hidden || reason == "doxxing" || reason == "harassment";
    let prefix = if is_urgent { "[URGENT]" } else { "[Alert]" };
    let subject = if auto_hidden {
        format!("{prefix} Post Auto-Hidden ({distinct_reports} reports): {post_id}")
    } else {
        format!("{prefix} Post Reported ({reason}): {post_id}")
    };

    enqueue_admin_alert(
        &state.db,
        &state.config,
        &state.notif_notify,
        "post_report",
        Some(&format!("post_report:{post_id}:{auto_hidden}")),
        &subject,
        &format!(
            "Post ID: {post_id}\nTitle: {post_title}\nReason: {reason}\nDistinct Reports: {distinct_reports}\nAuto-hidden: {auto_hidden}\nDetails: {}",
            req.details.as_deref().unwrap_or("None")
        ),
        json!({
            "post_id": post_id,
            "reason": reason,
            "distinct_reports": distinct_reports,
            "auto_hidden": auto_hidden,
        }),
    )
    .await?;

    Ok(Json(ReportResponse { reported: true }))
}

#[derive(Debug, Deserialize)]
struct SearchFeedQuery {
    #[serde(default)]
    q: String,
    cursor: Option<String>,
    limit: Option<i64>,
}

async fn search_feed(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<SearchFeedQuery>,
) -> AppResult<Json<PaginatedResponse<FeedPostDto>>> {
    let query_str = q.q.trim();
    if query_str.is_empty() {
        return Ok(Json(PaginatedResponse {
            items: Vec::new(),
            next_cursor: None,
        }));
    }

    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let like_pattern = format!("%{query_str}%");

    let rows: Vec<FeedPostRow> = sqlx::query_as(
        r#"
        SELECT
            p.id, p.kind, p.category, p.audience, p.is_anon, p.title, p.body,
            p.location_label, p.tags, p.image_urls, p.audio_media_id, p.audio_url,
            p.voice_mask, p.audio_duration_label, p.waveform_bars, p.target_confession_id,
            p.clues, p.poll_id, p.poll_question, p.poll_expires_at, p.expires_at,
            p.score, p.comment_count, p.hot_score, p.created_at,
            u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
            u.gender_label AS author_gender_label,
            COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
            COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
            cf.guess_count AS guess_count
        FROM posts p
        JOIN users u ON u.id = p.author_id
        LEFT JOIN post_votes pv ON pv.post_id = p.id AND pv.user_id = $1
        LEFT JOIN post_user_states pus ON pus.post_id = p.id AND pus.user_id = $1
        LEFT JOIN confessions cf ON cf.id = p.target_confession_id
        WHERE NOT p.is_hidden
          AND (p.expires_at IS NULL OR p.expires_at > NOW())
          AND COALESCE(pus.is_hidden, FALSE) = FALSE
          AND (
              p.search_vector @@ websearch_to_tsquery('english', $2)
              OR p.title ILIKE $3
              OR p.body ILIKE $3
              OR array_to_string(p.tags, ' ') ILIKE $3
              OR (NOT p.is_anon AND COALESCE(u.handle, '') ILIKE $3)
          )
          AND (NOT $4 OR (p.created_at, p.id) < ($5, $6))
        ORDER BY p.created_at DESC, p.id DESC
        LIMIT $7
        "#,
    )
    .bind(auth.user_id)
    .bind(query_str)
    .bind(&like_pattern)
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

    let items = hydrate_feed_posts(&state.db, auth.user_id, trimmed).await?;
    Ok(Json(PaginatedResponse { items, next_cursor }))
}

#[derive(Debug, Clone, Serialize)]
pub struct TrendingTopicDto {
    rank: String,
    hashtag: String,
    summary: String,
    is_hot: bool,
    post_count: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct VisualWhisperDto {
    id: Uuid,
    title: String,
    subtitle: String,
    image_url: Option<String>,
    target_thread_id: Uuid,
}

#[derive(Debug, Clone, Serialize)]
pub struct CampusChannelDto {
    id: &'static str,
    emoji: &'static str,
    title: &'static str,
    subtitle: &'static str,
    target_filter: Option<&'static str>,
    target_route: Option<&'static str>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveryResponse {
    trending_headline: String,
    trending_topics: Vec<TrendingTopicDto>,
    visual_whispers: Vec<VisualWhisperDto>,
    channels: Vec<CampusChannelDto>,
    all_tags: Vec<String>,
}

async fn get_search_discovery(
    _auth: AuthUser,
    State(state): State<AppState>,
) -> AppResult<Json<DiscoveryResponse>> {
    let cached = state
        .hot_cache
        .discovery
        .get_or_load(|| load_search_discovery(&state.db))
        .await?;
    Ok(Json((*cached).clone()))
}

async fn load_search_discovery(db: &PgPool) -> AppResult<DiscoveryResponse> {
    let trending_headline = compute_trending_headline(db).await?;

    let tag_rows: Vec<(String, i64)> = sqlx::query_as(
        r#"
        SELECT tag, COUNT(*)::bigint AS cnt
        FROM posts p, UNNEST(p.tags) AS tag
        WHERE NOT p.is_hidden
          AND p.created_at > NOW() - INTERVAL '7 days'
        GROUP BY tag
        ORDER BY cnt DESC, tag ASC
        LIMIT 12
        "#,
    )
    .fetch_all(db)
    .await?;

    let mut trending_topics: Vec<TrendingTopicDto> = tag_rows
        .iter()
        .take(5)
        .enumerate()
        .map(|(i, (tag, cnt))| TrendingTopicDto {
            rank: format!("{:02}", i + 1),
            hashtag: tag.clone(),
            summary: format!("{cnt} active campus whispers"),
            is_hot: i < 2 || *cnt >= 5,
            post_count: *cnt,
        })
        .collect();

    if trending_topics.is_empty() {
        trending_topics = vec![
            TrendingTopicDto {
                rank: "01".to_string(),
                hashtag: "#SpringSpree26".to_string(),
                summary: "Live fest chatter & lineup rumors".to_string(),
                is_hot: true,
                post_count: 0,
            },
            TrendingTopicDto {
                rank: "02".to_string(),
                hashtag: "#1.8KHostel".to_string(),
                summary: "Late-night mess & terrace threads".to_string(),
                is_hot: true,
                post_count: 0,
            },
            TrendingTopicDto {
                rank: "03".to_string(),
                hashtag: "#Placements".to_string(),
                summary: "Prep notes & interview threads".to_string(),
                is_hot: false,
                post_count: 0,
            },
        ];
    }

    let visual_rows: Vec<(Uuid, String, Option<String>, Vec<String>)> = sqlx::query_as(
        r#"
        SELECT id, title, location_label, image_urls
        FROM posts
        WHERE NOT is_hidden
          AND array_length(image_urls, 1) > 0
          AND (expires_at IS NULL OR expires_at > NOW())
        ORDER BY created_at DESC
        LIMIT 6
        "#,
    )
    .fetch_all(db)
    .await?;

    let visual_whispers = visual_rows
        .into_iter()
        .map(|(id, title, loc, imgs)| VisualWhisperDto {
            id,
            title,
            subtitle: loc.unwrap_or_else(|| "Campus Snap".to_string()),
            image_url: imgs.into_iter().next(),
            target_thread_id: id,
        })
        .collect();

    let mut all_tags: Vec<String> = tag_rows.into_iter().map(|(t, _)| t).collect();
    for fallback in [
        "#Campus",
        "#SpringSpree26",
        "#1.8KHostel",
        "#Placements",
        "#Movies",
        "#Confessions",
        "#MidnightChai",
        "#ECELab",
    ] {
        if !all_tags.iter().any(|t| t.eq_ignore_ascii_case(fallback)) {
            all_tags.push(fallback.to_string());
        }
    }

    let channels = vec![
        CampusChannelDto {
            id: "ch_hot",
            emoji: "🔥",
            title: "Campus Hot",
            subtitle: "Top trending threads right now",
            target_filter: Some("hot"),
            target_route: None,
        },
        CampusChannelDto {
            id: "ch_guess",
            emoji: "🎭",
            title: "Guess Who",
            subtitle: "Anonymous confessions & clue drops",
            target_filter: Some("confessions"),
            target_route: Some("/confessions"),
        },
        CampusChannelDto {
            id: "ch_whisper",
            emoji: "🎙️",
            title: "Whisper Tapes",
            subtitle: "Voice-masked campus audio notes",
            target_filter: Some("whisper"),
            target_route: None,
        },
        CampusChannelDto {
            id: "ch_movies",
            emoji: "🎬",
            title: "Movies & Music",
            subtitle: "Screenings, reviews & playlists",
            target_filter: Some("movies"),
            target_route: None,
        },
    ];

    Ok(DiscoveryResponse {
        trending_headline,
        trending_topics,
        visual_whispers,
        channels,
        all_tags,
    })
}

#[derive(Debug, Serialize)]
struct RecentSearchesResponse {
    terms: Vec<String>,
}

async fn get_recent_searches(
    auth: AuthUser,
    State(state): State<AppState>,
) -> AppResult<Json<RecentSearchesResponse>> {
    let terms = fetch_recent_terms(&state.db, auth.user_id).await?;
    Ok(Json(RecentSearchesResponse { terms }))
}

#[derive(Debug, Deserialize)]
struct AddRecentSearchRequest {
    term: String,
}

async fn add_recent_search(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<AddRecentSearchRequest>,
) -> AppResult<Json<RecentSearchesResponse>> {
    let term = req.term.trim();
    if term.is_empty() {
        return Err(AppError::validation_field("term", "Search term cannot be empty."));
    }

    let mut terms = fetch_recent_terms(&state.db, auth.user_id).await?;
    terms.retain(|t| !t.eq_ignore_ascii_case(term));
    terms.insert(0, term.to_string());
    terms.truncate(12);

    sqlx::query("UPDATE users SET recent_searches = $2, updated_at = NOW() WHERE id = $1")
        .bind(auth.user_id)
        .bind(&terms)
        .execute(&state.db)
        .await?;

    Ok(Json(RecentSearchesResponse { terms }))
}

#[derive(Debug, Deserialize)]
struct DeleteRecentQuery {
    term: Option<String>,
}

async fn delete_recent_searches(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<DeleteRecentQuery>,
) -> AppResult<StatusCode> {
    if let Some(term) = q.term.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        sqlx::query("UPDATE users SET recent_searches = array_remove(recent_searches, $2), updated_at = NOW() WHERE id = $1")
            .bind(auth.user_id)
            .bind(term)
            .execute(&state.db)
            .await?;
    } else {
        sqlx::query("UPDATE users SET recent_searches = '{}', updated_at = NOW() WHERE id = $1")
            .bind(auth.user_id)
            .execute(&state.db)
            .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn fetch_recent_terms(db: &PgPool, user_id: Uuid) -> AppResult<Vec<String>> {
    let terms: Vec<String> =
        sqlx::query_scalar("SELECT recent_searches FROM users WHERE id = $1")
            .bind(user_id)
            .fetch_one(db)
            .await?;
    Ok(terms)
}

async fn compute_trending_headline(db: &PgPool) -> AppResult<String> {
    let top_title: Option<String> = sqlx::query_scalar(
        r#"
        SELECT title FROM posts
        WHERE NOT is_hidden
          AND created_at > NOW() - INTERVAL '48 hours'
        ORDER BY hot_score DESC, score DESC
        LIMIT 1
        "#,
    )
    .fetch_optional(db)
    .await?;

    Ok(top_title.unwrap_or_else(|| "Live Campus Chatter".to_string()))
}
