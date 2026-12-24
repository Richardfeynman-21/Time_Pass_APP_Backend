use std::collections::HashMap;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{delete, get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    cache::AuthorPatch,
    error::{AppError, AppResult},
    middleware::{anti_doxx::validate_no_doxx, auth::AuthUser},
    modules::notifications::enqueue_admin_alert,
    pagination::{clamp_limit, Cursor, PaginatedResponse},
    realtime::events::ServerEvent,
    state::AppState,
    utils::{format_at_handle, format_duration_label, format_time_ago, resolve_public_avatar_emoji},
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/feed", get(get_feed))
        .route("/feed/search", get(search_feed))
        .route("/search/discovery", get(get_search_discovery))
        .route("/posts", post(create_post))
        .route("/posts/{post_id}", delete(delete_post))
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
    pub allow_multiple: bool,
    pub options: Vec<PollOptionDto>,
    pub user_voted_option_id: Option<Uuid>,
    pub user_voted_option_ids: Vec<Uuid>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FeedPostDto {
    pub id: Uuid,
    pub kind: String,
    pub author_handle: String,
    pub author_badge: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_emoji: Option<String>,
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
    pub tags: Vec<String>,
    pub poll: Option<PollSummaryDto>,
}

#[derive(Debug, Clone, FromRow)]
pub struct FeedPostRow {
    pub id: Uuid,
    pub kind: String,
    pub audience: String,
    pub is_anon: bool,
    pub title: String,
    pub body: String,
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
    pub poll_allow_multiple: bool,
    pub score: i32,
    pub comment_count: i32,
    pub created_at: DateTime<Utc>,
    pub author_id: Uuid,
    pub author_handle: Option<String>,
    pub author_is_nitw: bool,
    pub author_avatar_emoji: Option<String>,
    pub author_gender: Option<String>,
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

impl CachedFeedPage {
    pub fn has_author(&self, author_id: Uuid) -> bool {
        self.rows.iter().any(|r| r.author_id == author_id)
    }

    pub fn apply_author_patch(&mut self, author_id: Uuid, patch: &AuthorPatch) {
        for r in &mut self.rows {
            if r.author_id != author_id {
                continue;
            }
            if let Some(ref gender) = patch.gender {
                r.author_gender = Some(gender.clone());
            }
            // Confessions are always anonymous and never expose handle or avatar_emoji.
            if r.target_confession_id.is_some() {
                continue;
            }
            if let Some(ref handle) = patch.handle {
                r.author_handle = Some(handle.clone());
            }
            if !r.is_anon {
                if let Some(ref emoji) = patch.avatar_emoji {
                    r.author_avatar_emoji = Some(emoji.clone());
                }
            }
        }
    }
}

const FEED_CACHE_FETCH_LIMIT: i64 = 31;

fn map_feed_post_row(
    r: &FeedPostRow,
    user_vote_dir: i16,
    is_bookmarked: bool,
    poll_options: Option<Vec<PollOptionDto>>,
    user_voted_option_ids: Vec<Uuid>,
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
    let avatar_emoji = resolve_public_avatar_emoji(r.is_anon, r.author_avatar_emoji.as_deref());
    let gender_label = r
        .author_gender
        .as_deref()
        .map(str::trim)
        .filter(|g| !g.is_empty())
        .map(str::to_string);
    let user_vote = match user_vote_dir {
        1 => "up",
        -1 => "down",
        _ => "none",
    };
    let image_url = r.image_urls.first().cloned();
    let poll = r.poll_id.map(|pid| PollSummaryDto {
        id: pid,
        question: r.poll_question.clone(),
        allow_multiple: r.poll_allow_multiple,
        options: poll_options.unwrap_or_default(),
        user_voted_option_id: user_voted_option_ids.first().copied(),
        user_voted_option_ids,
    });
    let guesses = r.guess_count.unwrap_or(0);

    FeedPostDto {
        id: r.id,
        kind: r.kind.clone(),
        author_handle,
        author_badge,
        avatar_emoji,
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
        tags: r.tags.clone(),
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
    let mut user_votes_by_post: HashMap<Uuid, Vec<Uuid>> = HashMap::new();

    if !poll_post_ids.is_empty() {
        let vote_rows: Vec<PollUserVoteRow> = sqlx::query_as(
            r#"
            SELECT post_id, option_id
            FROM poll_votes
            WHERE post_id = ANY($1) AND user_id = $2
            ORDER BY created_at ASC, option_id ASC
            "#,
        )
        .bind(&poll_post_ids)
        .bind(user_id)
        .fetch_all(db)
        .await?;

        for v in vote_rows {
            user_votes_by_post
                .entry(v.post_id)
                .or_default()
                .push(v.option_id);
        }
    }

    let items = rows
        .iter()
        .map(|r| {
            let poll_opts = r
                .poll_id
                .map(|_| options_by_post.remove(&r.id).unwrap_or_default());
            let user_poll_opts = user_votes_by_post.remove(&r.id).unwrap_or_default();
            map_feed_post_row(
                r,
                r.user_vote_dir,
                r.is_bookmarked,
                poll_opts,
                user_poll_opts,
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
    #[serde(default = "default_all")]
    filter: String,
    cursor: Option<String>,
    limit: Option<i64>,
}

fn default_all() -> String {
    "all".to_string()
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
    poll_option_ids: Vec<Uuid>,
}

fn normalize_filter_key(raw: &str) -> &'static str {
    match raw {
        "confessions" => "confessions",
        "movies" => "movies",
        "whisper" => "whisper",
        _ => "all",
    }
}

fn encode_feed_cursor(last: &FeedPostRow) -> String {
    Cursor {
        created_at: last.created_at,
        id: last.id,
    }
    .encode()
}

async fn fetch_cached_feed_page(db: &PgPool, filter_key: &str) -> AppResult<CachedFeedPage> {
    let rows: Vec<FeedPostRow> = sqlx::query_as(
        r#"
        SELECT * FROM (
            SELECT
                p.id, p.kind, p.audience, p.is_anon, p.title, p.body,
                p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                p.voice_mask, p.audio_duration_label, p.waveform_bars,
                NULL::uuid AS target_confession_id,
                '{}'::text[] AS clues,
                p.poll_id, p.poll_question, p.poll_allow_multiple,
                p.score, p.comment_count, p.created_at,
                p.author_id, u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                CASE WHEN p.is_anon THEN NULL ELSE u.avatar_emoji END AS author_avatar_emoji,
                u.gender AS author_gender,
                0::smallint AS user_vote_dir,
                FALSE AS is_bookmarked,
                NULL::int AS guess_count
            FROM posts p
            JOIN users u ON u.id = p.author_id
            WHERE NOT p.is_hidden
              AND (
                  $1 = 'all'
                  OR ($1 = 'movies' AND (p.kind = 'movies' OR '#Movies' = ANY(p.tags) OR '#Cinema' = ANY(p.tags)))
                  OR ($1 = 'whisper' AND p.kind = 'whisperAudio')
              )

            UNION ALL

            SELECT
                c.id, 'guessWho'::text AS kind, 'campus'::text AS audience,
                TRUE AS is_anon,
                COALESCE(NULLIF(TRIM(c.confession_title), ''), '#' || c.number::text) AS title, c.body,
                ARRAY['#' || c.number::text] || CASE
                    WHEN LOWER(TRIM(c.confession_title)) = 'guess who' THEN ARRAY['#GuessWho', '#Confessions']::text[]
                    WHEN LOWER(TRIM(c.confession_title)) = 'ngl' THEN ARRAY['#NGL', '#Confessions']::text[]
                    ELSE ARRAY['#Confessions']::text[]
                END AS tags,
                '{}'::text[] AS image_urls,
                NULL::text AS audio_media_id, NULL::text AS audio_url,
                NULL::text AS voice_mask, NULL::text AS audio_duration_label,
                '{}'::double precision[] AS waveform_bars,
                c.id AS target_confession_id,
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
                NULL::uuid AS poll_id, NULL::text AS poll_question, FALSE AS poll_allow_multiple,
                c.score, c.guess_count AS comment_count, c.created_at,
                c.author_id, NULL::text AS author_handle, FALSE AS author_is_nitw,
                NULL::text AS author_avatar_emoji,
                u.gender AS author_gender,
                0::smallint AS user_vote_dir,
                FALSE AS is_bookmarked,
                c.guess_count AS guess_count
            FROM confessions c
            JOIN users u ON u.id = c.author_id
            WHERE NOT c.is_hidden
              AND $1 IN ('all', 'confessions')
        ) feed
        ORDER BY feed.created_at DESC, feed.id DESC
        LIMIT $2
        "#,
    )
    .bind(filter_key)
    .bind(FEED_CACHE_FETCH_LIMIT)
    .fetch_all(db)
    .await?;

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
            COALESCE(plv.option_ids, '{}'::uuid[]) AS poll_option_ids
        FROM UNNEST($2::uuid[]) AS p_id
        LEFT JOIN post_votes pv ON pv.post_id = p_id AND pv.user_id = $1
        LEFT JOIN post_user_states pus ON pus.post_id = p_id AND pus.user_id = $1
        LEFT JOIN (
            SELECT
                post_id,
                ARRAY_AGG(option_id ORDER BY created_at ASC, option_id ASC) AS option_ids
            FROM poll_votes
            WHERE user_id = $1
              AND post_id = ANY($2)
            GROUP BY post_id
        ) plv ON plv.post_id = p_id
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
    limit: i64,
    cached: &CachedFeedPage,
) -> AppResult<Option<FeedListResponse>> {
    if cached.rows.is_empty() {
        return Ok(Some(FeedListResponse {
            trending_headline: cached.trending_headline.clone(),
            items: Vec::new(),
            next_cursor: None,
        }));
    }

    let post_ids: Vec<Uuid> = cached.rows.iter().map(|r| r.id).collect();
    let overlays = fetch_user_feed_overlays(db, user_id, &post_ids).await?;

    let mut visible: Vec<&FeedPostRow> = cached
        .rows
        .iter()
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
        visible.last().map(|last| encode_feed_cursor(last))
    } else {
        None
    };

    let items = visible
        .into_iter()
        .map(|r| {
            let ov = overlays.get(&r.id);
            let vote_dir = ov.map_or(0, |o| o.vote_dir);
            let is_bookmarked = ov.is_some_and(|o| o.is_bookmarked);
            let user_poll_opts = ov
                .map(|o| o.poll_option_ids.clone())
                .unwrap_or_default();
            let poll_opts = r
                .poll_id
                .map(|_| cached.poll_options.get(&r.id).cloned().unwrap_or_default());
            map_feed_post_row(r, vote_dir, is_bookmarked, poll_opts, user_poll_opts)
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
            build_cached_feed_response(&state.db, auth.user_id, limit, &cached).await?
        {
            return Ok(Json(resp));
        }
    }

    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<FeedPostRow> = sqlx::query_as(
        r#"
        SELECT
            feed.id, feed.kind, feed.audience, feed.is_anon, feed.title, feed.body,
            feed.tags, feed.image_urls, feed.audio_media_id, feed.audio_url,
            feed.voice_mask, feed.audio_duration_label, feed.waveform_bars,
            feed.target_confession_id, feed.clues, feed.poll_id, feed.poll_question, feed.poll_allow_multiple,
            feed.score, feed.comment_count, feed.created_at,
            feed.author_id, feed.author_handle, feed.author_is_nitw, feed.author_avatar_emoji, feed.author_gender,
            COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
            COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
            feed.guess_count
        FROM (
            SELECT
                p.id, p.kind, p.audience, p.is_anon, p.title, p.body,
                p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                p.voice_mask, p.audio_duration_label, p.waveform_bars,
                NULL::uuid AS target_confession_id,
                '{}'::text[] AS clues,
                p.poll_id, p.poll_question, p.poll_allow_multiple,
                p.score, p.comment_count, p.created_at,
                p.author_id, u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                CASE WHEN p.is_anon THEN NULL ELSE u.avatar_emoji END AS author_avatar_emoji,
                u.gender AS author_gender,
                NULL::int AS guess_count
            FROM posts p
            JOIN users u ON u.id = p.author_id
            WHERE NOT p.is_hidden
              AND (
                  $2 = 'all'
                  OR ($2 = 'movies' AND (p.kind = 'movies' OR '#Movies' = ANY(p.tags) OR '#Cinema' = ANY(p.tags)))
                  OR ($2 = 'whisper' AND p.kind = 'whisperAudio')
              )

            UNION ALL

            SELECT
                c.id, 'guessWho'::text AS kind, 'campus'::text AS audience,
                TRUE AS is_anon,
                COALESCE(NULLIF(TRIM(c.confession_title), ''), '#' || c.number::text) AS title, c.body,
                ARRAY['#' || c.number::text] || CASE
                    WHEN LOWER(TRIM(c.confession_title)) = 'guess who' THEN ARRAY['#GuessWho', '#Confessions']::text[]
                    WHEN LOWER(TRIM(c.confession_title)) = 'ngl' THEN ARRAY['#NGL', '#Confessions']::text[]
                    ELSE ARRAY['#Confessions']::text[]
                END AS tags,
                '{}'::text[] AS image_urls,
                NULL::text AS audio_media_id, NULL::text AS audio_url,
                NULL::text AS voice_mask, NULL::text AS audio_duration_label,
                '{}'::double precision[] AS waveform_bars,
                c.id AS target_confession_id,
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
                NULL::uuid AS poll_id, NULL::text AS poll_question, FALSE AS poll_allow_multiple,
                c.score, c.guess_count AS comment_count, c.created_at,
                c.author_id, NULL::text AS author_handle, FALSE AS author_is_nitw,
                NULL::text AS author_avatar_emoji,
                u.gender AS author_gender,
                c.guess_count AS guess_count
            FROM confessions c
            JOIN users u ON u.id = c.author_id
            WHERE NOT c.is_hidden
              AND $2 IN ('all', 'confessions')
        ) feed
        LEFT JOIN post_votes pv ON pv.post_id = feed.id AND pv.user_id = $1
        LEFT JOIN post_user_states pus ON pus.post_id = feed.id AND pus.user_id = $1
        WHERE COALESCE(pus.is_hidden, FALSE) = FALSE
          AND (NOT $3 OR (feed.created_at, feed.id) < ($4, $5))
        ORDER BY feed.created_at DESC, feed.id DESC
        LIMIT $6
        "#,
    )
    .bind(auth.user_id)
    .bind(filter_key)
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
        trimmed.last().map(encode_feed_cursor)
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
    question: Option<String>,
    #[serde(default)]
    allow_multiple: bool,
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
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    image_media_ids: Vec<String>,
    audio_media_id: Option<String>,
    voice_mask: Option<String>,
    poll: Option<CreatePollInput>,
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

    if req.is_anon || req.kind == "whisperAudio" {
        validate_no_doxx(title, Some("title"))?;
        validate_no_doxx(body, Some("body"))?;
    }

    let requested_kind = match req.kind.as_str() {
        "standard" | "movies" | "whisperAudio" => req.kind.as_str(),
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

    let kind = if requested_kind == "standard"
        && tags
            .iter()
            .any(|t| t.eq_ignore_ascii_case("#Movies") || t.eq_ignore_ascii_case("#Cinema"))
    {
        "movies"
    } else {
        requested_kind
    };

    let now = Utc::now();

    let mut poll_id: Option<Uuid> = None;
    let mut poll_question: Option<String> = None;
    let mut poll_allow_multiple = false;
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
            poll_allow_multiple = poll_in.allow_multiple;
            poll_options_clean = cleaned;
        }
    }

    let post_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO posts (
            author_id, kind, audience, is_anon, title, body,
            tags, image_urls, audio_media_id, audio_url,
            voice_mask, audio_duration_label, waveform_bars,
            poll_id, poll_question, poll_allow_multiple, created_at
        )
        VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12, $13,
            $14, $15, $16, $17
        )
        RETURNING id
        "#,
    )
    .bind(auth.user_id)
    .bind(kind)
    .bind(audience)
    .bind(req.is_anon)
    .bind(title)
    .bind(body)
    .bind(&tags)
    .bind(&image_urls)
    .bind(&req.audio_media_id)
    .bind(&audio_url)
    .bind(&voice_mask)
    .bind(&audio_duration_label)
    .bind(&waveform_bars)
    .bind(poll_id)
    .bind(&poll_question)
    .bind(poll_allow_multiple)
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
    let mut created = items
        .pop()
        .ok_or_else(|| AppError::Internal("Created post disappeared".to_string()))?;
    created.avatar_emoji = None;

    Ok((StatusCode::CREATED, Json(created)))
}

async fn delete_post(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
) -> AppResult<StatusCode> {
    let mut tx = state.db.begin().await?;

    let post_row: Option<(Uuid, Vec<String>, Option<String>)> = sqlx::query_as(
        "SELECT author_id, image_urls, audio_media_id FROM posts WHERE id = $1 FOR UPDATE",
    )
    .bind(post_id)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some((author_id, image_urls, audio_media_id)) = post_row {
        if author_id != auth.user_id {
            return Err(AppError::Forbidden(
                "You can only delete your own posts.".to_string(),
            ));
        }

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
                "DELETE FROM media_assets WHERE public_url = ANY($1) AND user_id = $2 RETURNING r2_key",
            )
            .bind(&image_urls)
            .bind(auth.user_id)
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
            "DELETE FROM moderation_reports WHERE target_type = 'post' AND target_id = $1",
        )
        .bind(post_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query("DELETE FROM posts WHERE id = $1 AND author_id = $2")
            .bind(post_id)
            .bind(auth.user_id)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        state.hot_cache.invalidate_feeds();
        state.hot_cache.invalidate_discovery();
        crate::modules::media::spawn_media_object_cleanup(&state, media_keys_to_delete);

        return Ok(StatusCode::NO_CONTENT);
    }

    let conf_row: Option<(Uuid, bool)> = sqlx::query_as(
        "SELECT author_id, is_featured FROM confessions WHERE id = $1 FOR UPDATE",
    )
    .bind(post_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((author_id, was_featured)) = conf_row else {
        return Err(AppError::NotFound("Post not found.".to_string()));
    };

    if author_id != auth.user_id {
        return Err(AppError::Forbidden(
            "You can only delete your own confessions.".to_string(),
        ));
    }

    sqlx::query("DELETE FROM post_votes WHERE post_id = $1")
        .bind(post_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM post_user_states WHERE post_id = $1")
        .bind(post_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM moderation_reports WHERE target_type = 'post' AND target_id = $1")
        .bind(post_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query("DELETE FROM confessions WHERE id = $1 AND author_id = $2")
        .bind(post_id)
        .bind(auth.user_id)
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

    tx.commit().await?;
    state.hot_cache.invalidate_all_content();

    Ok(StatusCode::NO_CONTENT)
}

pub async fn fetch_single_post_row(
    db: &PgPool,
    user_id: Uuid,
    post_id: Uuid,
) -> AppResult<FeedPostRow> {
    sqlx::query_as(
        r#"
        SELECT
            p.id, p.kind, p.audience, p.is_anon, p.title, p.body,
            p.tags, p.image_urls, p.audio_media_id, p.audio_url,
            p.voice_mask, p.audio_duration_label, p.waveform_bars,
            NULL::uuid AS target_confession_id,
            '{}'::text[] AS clues,
            p.poll_id, p.poll_question, p.poll_allow_multiple,
            p.score, p.comment_count, p.created_at,
            p.author_id, u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
            CASE WHEN p.is_anon THEN NULL ELSE u.avatar_emoji END AS author_avatar_emoji,
            u.gender AS author_gender,
            COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
            COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
            NULL::int AS guess_count
        FROM posts p
        JOIN users u ON u.id = p.author_id
        LEFT JOIN post_votes pv ON pv.post_id = p.id AND pv.user_id = $1
        LEFT JOIN post_user_states pus ON pus.post_id = p.id AND pus.user_id = $1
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

    let mut is_confession = false;
    let comment_count: i32 = if let Some(cnt) = sqlx::query_scalar::<_, i32>(
        "SELECT comment_count FROM posts WHERE id = $1 AND NOT is_hidden FOR UPDATE",
    )
    .bind(post_id)
    .fetch_optional(&mut *tx)
    .await?
    {
        cnt
    } else if let Some(cnt) = sqlx::query_scalar::<_, i32>(
        "SELECT guess_count FROM confessions WHERE id = $1 AND NOT is_hidden FOR UPDATE",
    )
    .bind(post_id)
    .fetch_optional(&mut *tx)
    .await?
    {
        is_confession = true;
        cnt
    } else {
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

    if is_confession {
        sqlx::query("UPDATE confessions SET score = $2 WHERE id = $1")
            .bind(post_id)
            .bind(score)
            .execute(&mut *tx)
            .await?;
    } else {
        sqlx::query("UPDATE posts SET score = $2 WHERE id = $1")
            .bind(post_id)
            .bind(score)
            .execute(&mut *tx)
            .await?;
    }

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
    #[serde(default)]
    option_id: Option<Uuid>,
    #[serde(default)]
    option_ids: Option<Vec<Uuid>>,
}

#[derive(Debug, Serialize)]
struct PollVoteResponse {
    poll: PollSummaryDto,
}

fn resolve_poll_vote_option_ids(
    req: &PollVoteRequest,
    allow_multiple: bool,
) -> AppResult<Vec<Uuid>> {
    let raw_ids: Vec<Uuid> = if let Some(ref ids) = req.option_ids {
        ids.clone()
    } else if let Some(id) = req.option_id {
        vec![id]
    } else {
        return Err(AppError::validation_field(
            "option_ids",
            "Provide option_id or option_ids.",
        ));
    };

    let mut deduped = Vec::with_capacity(raw_ids.len());
    for id in raw_ids {
        if !deduped.contains(&id) {
            deduped.push(id);
        }
    }

    if !allow_multiple && deduped.len() > 1 {
        return Err(AppError::validation_field(
            "option_ids",
            "This poll only allows selecting one option.",
        ));
    }

    Ok(deduped)
}

async fn vote_poll(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
    Json(req): Json<PollVoteRequest>,
) -> AppResult<Json<PollVoteResponse>> {
    let mut tx = state.db.begin().await?;

    let post_poll: Option<(Option<Uuid>, Option<String>, bool)> = sqlx::query_as(
        "SELECT poll_id, poll_question, poll_allow_multiple FROM posts WHERE id = $1 AND NOT is_hidden",
    )
    .bind(post_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((Some(poll_id), poll_question, poll_allow_multiple)) = post_poll else {
        return Err(AppError::NotFound("Poll not found for this post.".to_string()));
    };

    let selected_ids = resolve_poll_vote_option_ids(&req, poll_allow_multiple)?;

    if !selected_ids.is_empty() {
        let valid_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM poll_options WHERE post_id = $1 AND id = ANY($2)",
        )
        .bind(post_id)
        .bind(&selected_ids)
        .fetch_one(&mut *tx)
        .await?;
        if valid_count != selected_ids.len() as i64 {
            let field = if req.option_ids.is_some() {
                "option_ids"
            } else {
                "option_id"
            };
            return Err(AppError::validation_field(
                field,
                "Invalid poll option for this post.",
            ));
        }
    }

    sqlx::query("DELETE FROM poll_votes WHERE post_id = $1 AND user_id = $2")
        .bind(post_id)
        .bind(auth.user_id)
        .execute(&mut *tx)
        .await?;

    if !selected_ids.is_empty() {
        sqlx::query(
            r#"
            INSERT INTO poll_votes (post_id, user_id, option_id)
            SELECT $1, $2, opt_id
            FROM UNNEST($3::uuid[]) AS opt_id
            "#,
        )
        .bind(post_id)
        .bind(auth.user_id)
        .bind(&selected_ids)
        .execute(&mut *tx)
        .await?;
    }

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
            allow_multiple: poll_allow_multiple,
            options: opt_rows
                .into_iter()
                .map(|o| PollOptionDto {
                    id: o.id,
                    text: o.option_text,
                    votes: o.votes_count,
                })
                .collect(),
            user_voted_option_id: selected_ids.first().copied(),
            user_voted_option_ids: selected_ids,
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
pub struct ReportResponse {
    pub reported: bool,
}

pub fn validate_report_reason(raw: &str) -> AppResult<&'static str> {
    match raw.trim() {
        "harassment" => Ok("harassment"),
        "doxxing" => Ok("doxxing"),
        "spam" => Ok("spam"),
        "other" => Ok("other"),
        _ => Err(AppError::validation_field(
            "reason",
            "reason must be harassment, doxxing, spam, or other.",
        )),
    }
}

pub async fn submit_content_report(
    state: &AppState,
    reporter_id: Uuid,
    content_id: Uuid,
    is_confession: bool,
    content_title: &str,
    reason: &str,
    details: Option<&str>,
) -> AppResult<ReportResponse> {
    let clean_details = details.map(str::trim).filter(|s| !s.is_empty());

    state.report_rate_limiter.check_and_record(reporter_id)?;

    let mut tx = state.db.begin().await?;

    sqlx::query(
        r#"
        INSERT INTO moderation_reports (target_type, target_id, reporter_id, reason, details)
        VALUES ('post', $1, $2, $3, $4)
        ON CONFLICT (target_type, target_id, reporter_id) WHERE target_type IN ('post', 'user')
        DO UPDATE SET reason = EXCLUDED.reason, details = EXCLUDED.details
        "#,
    )
    .bind(content_id)
    .bind(reporter_id)
    .bind(reason)
    .bind(clean_details)
    .execute(&mut *tx)
    .await?;

    let distinct_reports: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT reporter_id) FROM moderation_reports WHERE target_type = 'post' AND target_id = $1",
    )
    .bind(content_id)
    .fetch_one(&mut *tx)
    .await?;

    let mut auto_hidden = false;
    if distinct_reports >= 3 {
        if is_confession {
            sqlx::query("UPDATE confessions SET is_hidden = TRUE WHERE id = $1")
                .bind(content_id)
                .execute(&mut *tx)
                .await?;
        } else {
            sqlx::query("UPDATE posts SET is_hidden = TRUE WHERE id = $1")
                .bind(content_id)
                .execute(&mut *tx)
                .await?;
        }
        auto_hidden = true;
    }

    tx.commit().await?;

    if auto_hidden {
        if is_confession {
            state.hot_cache.invalidate_confessions();
        }
        state.hot_cache.invalidate_feeds();
        state.hot_cache.invalidate_discovery();
    }

    let is_urgent = auto_hidden || reason == "doxxing" || reason == "harassment";
    let prefix = if is_urgent { "[URGENT]" } else { "[Alert]" };
    let label = if is_confession { "Confession" } else { "Post" };
    let subject = if auto_hidden {
        format!("{prefix} {label} Auto-Hidden ({distinct_reports} reports): {content_id}")
    } else {
        format!("{prefix} {label} Reported ({reason}): {content_id}")
    };

    enqueue_admin_alert(
        &state.db,
        &state.config,
        &state.notif_notify,
        "post_report",
        Some(&format!("post_report:{content_id}:{auto_hidden}")),
        &subject,
        &format!(
            "{label} ID: {content_id}\nTitle: {content_title}\nReason: {reason}\nDistinct Reports: {distinct_reports}\nAuto-hidden: {auto_hidden}\nDetails: {}",
            clean_details.unwrap_or("None")
        ),
        json!({
            "post_id": content_id,
            "is_confession": is_confession,
            "reason": reason,
            "distinct_reports": distinct_reports,
            "auto_hidden": auto_hidden,
        }),
    )
    .await?;

    Ok(ReportResponse { reported: true })
}

async fn report_post(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(post_id): Path<Uuid>,
    Json(req): Json<ReportPostRequest>,
) -> AppResult<Json<ReportResponse>> {
    let reason = validate_report_reason(&req.reason)?;

    let (is_confession, post_title): (bool, String) =
        if let Some(title) = sqlx::query_scalar::<_, String>("SELECT title FROM posts WHERE id = $1")
            .bind(post_id)
            .fetch_optional(&state.db)
            .await?
        {
            (false, title)
        } else if let Some(title) = sqlx::query_scalar::<_, String>(
            "SELECT COALESCE(NULLIF(TRIM(confession_title), ''), '#' || number::text) FROM confessions WHERE id = $1",
        )
        .bind(post_id)
        .fetch_optional(&state.db)
        .await?
        {
            (true, title)
        } else {
            return Err(AppError::NotFound("Post not found.".to_string()));
        };

    let resp = submit_content_report(
        &state,
        auth.user_id,
        post_id,
        is_confession,
        &post_title,
        reason,
        req.details.as_deref(),
    )
    .await?;

    Ok(Json(resp))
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
            feed.id, feed.kind, feed.audience, feed.is_anon, feed.title, feed.body,
            feed.tags, feed.image_urls, feed.audio_media_id, feed.audio_url,
            feed.voice_mask, feed.audio_duration_label, feed.waveform_bars,
            feed.target_confession_id, feed.clues, feed.poll_id, feed.poll_question, feed.poll_allow_multiple,
            feed.score, feed.comment_count, feed.created_at,
            feed.author_id, feed.author_handle, feed.author_is_nitw, feed.author_avatar_emoji, feed.author_gender,
            COALESCE(pv.direction, 0)::smallint AS user_vote_dir,
            COALESCE(pus.is_bookmarked, FALSE) AS is_bookmarked,
            feed.guess_count
        FROM (
            SELECT
                p.id, p.kind, p.audience, p.is_anon, p.title, p.body,
                p.tags, p.image_urls, p.audio_media_id, p.audio_url,
                p.voice_mask, p.audio_duration_label, p.waveform_bars,
                NULL::uuid AS target_confession_id,
                '{}'::text[] AS clues,
                p.poll_id, p.poll_question, p.poll_allow_multiple,
                p.score, p.comment_count, p.created_at,
                p.author_id, u.handle AS author_handle, u.is_nitw_student AS author_is_nitw,
                CASE WHEN p.is_anon THEN NULL ELSE u.avatar_emoji END AS author_avatar_emoji,
                u.gender AS author_gender,
                NULL::int AS guess_count
            FROM posts p
            JOIN users u ON u.id = p.author_id
            WHERE NOT p.is_hidden
              AND (
                  p.search_vector @@ websearch_to_tsquery('english', $2)
                  OR p.title ILIKE $3
                  OR p.body ILIKE $3
                  OR array_to_string(p.tags, ' ') ILIKE $3
                  OR (NOT p.is_anon AND COALESCE(u.handle, '') ILIKE $3)
              )

            UNION ALL

            SELECT
                c.id, 'guessWho'::text AS kind, 'campus'::text AS audience,
                TRUE AS is_anon,
                COALESCE(NULLIF(TRIM(c.confession_title), ''), '#' || c.number::text) AS title, c.body,
                ARRAY['#' || c.number::text] || CASE
                    WHEN LOWER(TRIM(c.confession_title)) = 'guess who' THEN ARRAY['#GuessWho', '#Confessions']::text[]
                    WHEN LOWER(TRIM(c.confession_title)) = 'ngl' THEN ARRAY['#NGL', '#Confessions']::text[]
                    ELSE ARRAY['#Confessions']::text[]
                END AS tags,
                '{}'::text[] AS image_urls,
                NULL::text AS audio_media_id, NULL::text AS audio_url,
                NULL::text AS voice_mask, NULL::text AS audio_duration_label,
                '{}'::double precision[] AS waveform_bars,
                c.id AS target_confession_id,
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
                NULL::uuid AS poll_id, NULL::text AS poll_question, FALSE AS poll_allow_multiple,
                c.score, c.guess_count AS comment_count, c.created_at,
                c.author_id, NULL::text AS author_handle, FALSE AS author_is_nitw,
                NULL::text AS author_avatar_emoji,
                u.gender AS author_gender,
                c.guess_count AS guess_count
            FROM confessions c
            JOIN users u ON u.id = c.author_id
            WHERE NOT c.is_hidden
              AND (
                  c.body ILIKE $3
                  OR COALESCE(c.confession_title, '') ILIKE $3
                  OR ('#' || c.number::text) ILIKE $3
                  OR COALESCE(c.first_letter_clue, '') ILIKE $3
                  OR COALESCE(c.first_letter_clue, '') ILIKE $3
                  OR COALESCE(c.branch_clue, '') ILIKE $3
                  OR array_to_string(COALESCE(c.custom_clues, '{}'), ' ') ILIKE $3
              )
        ) feed
        LEFT JOIN post_votes pv ON pv.post_id = feed.id AND pv.user_id = $1
        LEFT JOIN post_user_states pus ON pus.post_id = feed.id AND pus.user_id = $1
        WHERE COALESCE(pus.is_hidden, FALSE) = FALSE
          AND (NOT $4 OR (feed.created_at, feed.id) < ($5, $6))
        ORDER BY feed.created_at DESC, feed.id DESC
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

    let visual_rows: Vec<(Uuid, String, Vec<String>)> = sqlx::query_as(
        r#"
        SELECT id, title, image_urls
        FROM posts
        WHERE NOT is_hidden
          AND array_length(image_urls, 1) > 0
        ORDER BY created_at DESC
        LIMIT 6
        "#,
    )
    .fetch_all(db)
    .await?;

    let visual_whispers = visual_rows
        .into_iter()
        .map(|(id, title, imgs)| VisualWhisperDto {
            id,
            title,
            subtitle: "Campus Snap".to_string(),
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
            id: "ch_all",
            emoji: "🕒",
            title: "All Campus",
            subtitle: "Latest timeline posts & confessions",
            target_filter: Some("all"),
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
        SELECT title FROM (
            SELECT title, score, created_at FROM posts
            WHERE NOT is_hidden AND created_at > NOW() - INTERVAL '48 hours'
            UNION ALL
            SELECT COALESCE(NULLIF(TRIM(confession_title), ''), '#' || number::text) AS title, score, created_at FROM confessions
            WHERE NOT is_hidden AND created_at > NOW() - INTERVAL '48 hours'
        ) recent
        ORDER BY score DESC, created_at DESC
        LIMIT 1
        "#,
    )
    .fetch_optional(db)
    .await?;

    Ok(top_title.unwrap_or_else(|| "Live Campus Chatter".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_feed_row(is_anon: bool) -> FeedPostRow {
        FeedPostRow {
            id: Uuid::nil(),
            kind: "standard".to_string(),
            audience: "campus".to_string(),
            is_anon,
            title: "Hello".to_string(),
            body: "World".to_string(),
            tags: Vec::new(),
            image_urls: Vec::new(),
            audio_media_id: None,
            audio_url: None,
            voice_mask: None,
            audio_duration_label: None,
            waveform_bars: Vec::new(),
            target_confession_id: None,
            clues: Vec::new(),
            poll_id: None,
            poll_question: None,
            poll_allow_multiple: false,
            score: 1,
            comment_count: 0,
            created_at: Utc::now(),
            author_id: Uuid::from_u128(1),
            author_handle: Some("alice".to_string()),
            author_is_nitw: true,
            author_avatar_emoji: Some("🦊".to_string()),
            author_gender: None,
            user_vote_dir: 0,
            is_bookmarked: false,
            guess_count: None,
        }
    }

    #[test]
    fn feed_post_dto_passes_avatar_emoji_only_when_not_anonymous() {
        let public_dto = map_feed_post_row(&sample_feed_row(false), 0, false, None, Vec::new());
        assert_eq!(public_dto.avatar_emoji.as_deref(), Some("🦊"));
        let public_json = serde_json::to_value(&public_dto).unwrap();
        assert_eq!(public_json["avatar_emoji"], "🦊");

        let anon_dto = map_feed_post_row(&sample_feed_row(true), 0, false, None, Vec::new());
        assert_eq!(anon_dto.avatar_emoji, None);
        let anon_json = serde_json::to_value(&anon_dto).unwrap();
        assert!(anon_json.get("avatar_emoji").is_none());
    }

    #[test]
    fn cached_feed_page_patches_only_target_author_and_preserves_anon_privacy() {
        let target_author = Uuid::from_u128(1);
        let other_author = Uuid::from_u128(2);

        let public_row = sample_feed_row(false);
        let mut anon_row = sample_feed_row(true);
        anon_row.id = Uuid::from_u128(10);
        anon_row.author_avatar_emoji = None;

        let mut other_row = sample_feed_row(false);
        other_row.id = Uuid::from_u128(20);
        other_row.author_id = other_author;

        let mut page = CachedFeedPage {
            trending_headline: "Hot".to_string(),
            rows: vec![public_row, anon_row, other_row],
            poll_options: HashMap::new(),
        };

        assert!(page.has_author(target_author));
        assert!(!page.has_author(Uuid::from_u128(99)));

        page.apply_author_patch(
            target_author,
            &AuthorPatch {
                handle: Some("alice_new".to_string()),
                avatar_emoji: Some("🚀".to_string()),
                gender: Some("Female".to_string()),
            },
        );

        assert_eq!(page.rows[0].author_handle.as_deref(), Some("alice_new"));
        assert_eq!(page.rows[0].author_avatar_emoji.as_deref(), Some("🚀"));
        assert_eq!(page.rows[0].author_gender.as_deref(), Some("Female"));
        // Anonymous post never leaks avatar_emoji.
        assert_eq!(page.rows[1].author_avatar_emoji, None);
        // Other author's row stays untouched.
        assert_eq!(page.rows[2].author_handle.as_deref(), Some("alice"));
        assert_eq!(page.rows[2].author_avatar_emoji.as_deref(), Some("🦊"));
    }

    #[test]
    fn validate_report_reason_accepts_allowed_values_and_rejects_others() {
        assert_eq!(validate_report_reason("harassment").unwrap(), "harassment");
        assert_eq!(validate_report_reason(" doxxing ").unwrap(), "doxxing");
        assert_eq!(validate_report_reason("spam").unwrap(), "spam");
        assert_eq!(validate_report_reason("other").unwrap(), "other");
        assert!(validate_report_reason("").is_err());
        assert!(validate_report_reason("abuse").is_err());
    }

    #[test]
    fn resolve_poll_vote_option_ids_validates_single_and_multi_select() {
        let a = Uuid::from_u128(1);
        let b = Uuid::from_u128(2);

        // Legacy single option_id works for both modes.
        let single_req = PollVoteRequest {
            option_id: Some(a),
            option_ids: None,
        };
        assert_eq!(resolve_poll_vote_option_ids(&single_req, false).unwrap(), vec![a]);
        assert_eq!(resolve_poll_vote_option_ids(&single_req, true).unwrap(), vec![a]);

        // Multi-select deduplicates while preserving order.
        let multi_req = PollVoteRequest {
            option_id: None,
            option_ids: Some(vec![b, a, b]),
        };
        assert_eq!(
            resolve_poll_vote_option_ids(&multi_req, true).unwrap(),
            vec![b, a]
        );

        // Single-select rejects >1 distinct option.
        let err = resolve_poll_vote_option_ids(&multi_req, false).unwrap_err();
        assert!(matches!(err, AppError::Validation { .. }));

        // Single-select allows duplicate references to the same option.
        let dup_single = PollVoteRequest {
            option_id: None,
            option_ids: Some(vec![a, a]),
        };
        assert_eq!(
            resolve_poll_vote_option_ids(&dup_single, false).unwrap(),
            vec![a]
        );

        // Explicit empty option_ids clears vote.
        let clear_req = PollVoteRequest {
            option_id: None,
            option_ids: Some(vec![]),
        };
        assert!(resolve_poll_vote_option_ids(&clear_req, true)
            .unwrap()
            .is_empty());

        // Missing both option_id and option_ids fails validation.
        let missing = PollVoteRequest {
            option_id: None,
            option_ids: None,
        };
        assert!(matches!(
            resolve_poll_vote_option_ids(&missing, true).unwrap_err(),
            AppError::Validation { .. }
        ));
    }
}
