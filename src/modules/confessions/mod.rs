use std::collections::HashMap;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use rand::Rng;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    cache::AuthorPatch,
    error::{AppError, AppResult},
    middleware::{anti_doxx::validate_no_doxx, auth::AuthUser},
    modules::{
        feed::{submit_content_report, validate_report_reason, FeedPostDto, ReportResponse},
        notifications::{enqueue_fcm_push, FcmPushRequest},
    },
    pagination::{clamp_limit, Cursor, PaginatedResponse},
    state::AppState,
    utils::format_time_ago,
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/confessions", get(list_confessions).post(create_confession))
        .route("/confessions/{confession_id}", get(get_confession))
        .route(
            "/confessions/{confession_id}/guesses",
            get(list_guesses).post(create_guess),
        )
        .route("/confessions/{confession_id}/report", post(report_confession))
}

#[derive(Debug, Clone, Serialize)]
pub struct ConfessionGuessDto {
    pub id: Uuid,
    pub alias: String,
    pub guess_text: String,
    pub time_ago: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConfessionItemDto {
    pub id: Uuid,
    pub number: i32,
    pub confession_title: String,
    pub gender_label: String,
    pub time_ago: String,
    pub body: String,
    pub first_letter_clue: String,
    pub branch_clue: String,
    pub custom_clues: Option<Vec<String>>,
    pub post_without_clues: bool,
    pub guess_count: i32,
    pub guesses: Vec<ConfessionGuessDto>,
    pub is_featured: bool,
}

#[derive(Debug, Clone, FromRow)]
pub struct ConfessionRow {
    id: Uuid,
    number: i32,
    confession_title: String,
    body: String,
    first_letter_clue: Option<String>,
    branch_clue: Option<String>,
    custom_clues: Option<Vec<String>>,
    post_without_clues: bool,
    score: i32,
    guess_count: i32,
    is_featured: bool,
    created_at: DateTime<Utc>,
    author_id: Uuid,
    author_gender: Option<String>,
}

#[derive(Debug, Clone, FromRow)]
pub struct GuessRow {
    id: Uuid,
    confession_id: Uuid,
    alias_number: i32,
    guess_text: String,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct CachedConfessionEntry {
    pub row: ConfessionRow,
    pub guesses: Vec<GuessRow>,
}

#[derive(Debug, Clone)]
pub struct CachedConfessionsPage {
    pub entries: Vec<CachedConfessionEntry>,
}

impl CachedConfessionsPage {
    pub fn has_author(&self, author_id: Uuid) -> bool {
        self.entries.iter().any(|e| e.row.author_id == author_id)
    }

    pub fn apply_author_patch(&mut self, author_id: Uuid, patch: &AuthorPatch) {
        let Some(ref gender) = patch.gender else {
            return;
        };
        for entry in &mut self.entries {
            if entry.row.author_id == author_id {
                entry.row.author_gender = Some(gender.clone());
            }
        }
    }
}

const CONFESSIONS_CACHE_FETCH_LIMIT: i64 = 21;

#[derive(Debug, Deserialize)]
struct PaginationQuery {
    cursor: Option<String>,
    limit: Option<i64>,
}

fn map_guess_dto(g: &GuessRow) -> ConfessionGuessDto {
    ConfessionGuessDto {
        id: g.id,
        alias: format!("#Alias{}", g.alias_number),
        guess_text: g.guess_text.clone(),
        time_ago: format_time_ago(g.created_at),
    }
}

async fn fetch_top_guesses_by_confession(
    db: &PgPool,
    conf_ids: &[Uuid],
) -> AppResult<HashMap<Uuid, Vec<GuessRow>>> {
    let mut guesses_by_conf: HashMap<Uuid, Vec<GuessRow>> = HashMap::new();
    if conf_ids.is_empty() {
        return Ok(guesses_by_conf);
    }

    let guess_rows: Vec<GuessRow> = sqlx::query_as(
        r#"
        SELECT id, confession_id, alias_number, guess_text, created_at
        FROM (
            SELECT
                g.id, g.confession_id, g.alias_number, g.guess_text, g.created_at,
                ROW_NUMBER() OVER (PARTITION BY g.confession_id ORDER BY g.created_at DESC, g.id DESC) AS rn
            FROM confession_guesses g
            WHERE g.confession_id = ANY($1)
        ) sub
        WHERE rn <= 5
        ORDER BY created_at DESC, id DESC
        "#,
    )
    .bind(conf_ids)
    .fetch_all(db)
    .await?;

    for g in guess_rows {
        guesses_by_conf.entry(g.confession_id).or_default().push(g);
    }

    Ok(guesses_by_conf)
}

async fn fetch_confessions_page_1(db: &PgPool) -> AppResult<CachedConfessionsPage> {
    let rows: Vec<ConfessionRow> = sqlx::query_as(
        r#"
        SELECT
            c.id, c.number, c.confession_title, c.body, c.first_letter_clue, c.branch_clue,
            c.custom_clues, c.post_without_clues, c.score, c.guess_count,
            c.is_featured, c.created_at,
            c.author_id, u.gender AS author_gender
        FROM confessions c
        JOIN users u ON u.id = c.author_id
        WHERE NOT c.is_hidden
        ORDER BY c.created_at DESC, c.id DESC
        LIMIT $1
        "#,
    )
    .bind(CONFESSIONS_CACHE_FETCH_LIMIT)
    .fetch_all(db)
    .await?;

    let conf_ids: Vec<Uuid> = rows.iter().map(|c| c.id).collect();
    let mut guesses_by_conf = fetch_top_guesses_by_confession(db, &conf_ids).await?;

    let entries = rows
        .into_iter()
        .map(|row| {
            let guesses = guesses_by_conf.remove(&row.id).unwrap_or_default();
            CachedConfessionEntry { row, guesses }
        })
        .collect();

    Ok(CachedConfessionsPage { entries })
}

async fn list_confessions(
    _auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<PaginationQuery>,
) -> AppResult<Json<PaginatedResponse<ConfessionItemDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);

    if q.cursor.is_none() && limit <= 20 {
        let cached = state
            .hot_cache
            .confessions
            .get_or_load(|| fetch_confessions_page_1(&state.db))
            .await?;

        let take_n = (limit as usize).min(cached.entries.len());
        let has_more = cached.entries.len() as i64 > limit;
        let slice = &cached.entries[..take_n];

        let next_cursor = if has_more {
            slice.last().map(|last| {
                Cursor {
                    created_at: last.row.created_at,
                    id: last.row.id,
                }
                .encode()
            })
        } else {
            None
        };

        let items = slice
            .iter()
            .map(|entry| {
                let guesses = entry.guesses.iter().map(map_guess_dto).collect();
                map_confession_dto(entry.row.clone(), guesses)
            })
            .collect();

        return Ok(Json(PaginatedResponse { items, next_cursor }));
    }

    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<ConfessionRow> = sqlx::query_as(
        r#"
        SELECT
            c.id, c.number, c.confession_title, c.body, c.first_letter_clue, c.branch_clue,
            c.custom_clues, c.post_without_clues, c.score, c.guess_count,
            c.is_featured, c.created_at,
            c.author_id, u.gender AS author_gender
        FROM confessions c
        JOIN users u ON u.id = c.author_id
        WHERE NOT c.is_hidden
          AND (NOT $1 OR (c.created_at, c.id) < ($2, $3))
        ORDER BY c.created_at DESC, c.id DESC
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

    let conf_ids: Vec<Uuid> = trimmed.iter().map(|c| c.id).collect();
    let mut guesses_by_conf = fetch_top_guesses_by_confession(&state.db, &conf_ids).await?;

    let items = trimmed
        .into_iter()
        .map(|r| {
            let guesses = guesses_by_conf
                .remove(&r.id)
                .unwrap_or_default()
                .iter()
                .map(map_guess_dto)
                .collect();
            map_confession_dto(r, guesses)
        })
        .collect();

    Ok(Json(PaginatedResponse { items, next_cursor }))
}

async fn get_confession(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(confession_id): Path<Uuid>,
) -> AppResult<Json<ConfessionItemDto>> {
    let row: ConfessionRow = sqlx::query_as(
        r#"
        SELECT
            c.id, c.number, c.confession_title, c.body, c.first_letter_clue, c.branch_clue,
            c.custom_clues, c.post_without_clues, c.score, c.guess_count,
            c.is_featured, c.created_at,
            c.author_id, u.gender AS author_gender
        FROM confessions c
        JOIN users u ON u.id = c.author_id
        WHERE c.id = $1 AND NOT c.is_hidden
        "#,
    )
    .bind(confession_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Confession not found.".to_string()))?;

    let guess_rows: Vec<GuessRow> = sqlx::query_as(
        r#"
        SELECT id, confession_id, alias_number, guess_text, created_at
        FROM confession_guesses
        WHERE confession_id = $1
        ORDER BY created_at DESC, id DESC
        LIMIT 30
        "#,
    )
    .bind(confession_id)
    .fetch_all(&state.db)
    .await?;

    let guesses = guess_rows
        .into_iter()
        .map(|g| ConfessionGuessDto {
            id: g.id,
            alias: format!("#Alias{}", g.alias_number),
            guess_text: g.guess_text,
            time_ago: format_time_ago(g.created_at),
        })
        .collect();

    Ok(Json(map_confession_dto(row, guesses)))
}

#[derive(Debug, Deserialize)]
struct CreateConfessionRequest {
    #[serde(default, alias = "title")]
    confession_title: Option<String>,
    body: String,
    #[serde(default)]
    first_letter_clue: Option<String>,
    #[serde(default)]
    branch_clue: Option<String>,
    #[serde(default)]
    custom_clues: Option<Vec<String>>,
    #[serde(default)]
    post_without_clues: bool,
}

#[derive(Debug, Serialize)]
struct CreateConfessionResponse {
    confession: ConfessionItemDto,
    feed_post: FeedPostDto,
}

const CONFESSIONS_PER_DAY_LIMIT: i64 = 3;
const CONFESSION_RATE_WINDOW_HOURS: i64 = 24;

fn format_retry_wait(oldest_in_window: DateTime<Utc>, now: DateTime<Utc>) -> String {
    let unlock_at = oldest_in_window + chrono::Duration::hours(CONFESSION_RATE_WINDOW_HOURS);
    let secs = (unlock_at - now).num_seconds().max(60);
    let mins = (secs + 59) / 60;
    let hours = mins / 60;
    let rem_mins = mins % 60;
    if hours > 0 && rem_mins > 0 {
        format!("{hours}h {rem_mins}m")
    } else if hours > 0 {
        format!("{hours}h")
    } else {
        format!("{rem_mins}m")
    }
}

async fn create_confession(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<CreateConfessionRequest>,
) -> AppResult<(StatusCode, Json<CreateConfessionResponse>)> {
    let confession_title = req
        .confession_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| "Confession".to_string());
    validate_no_doxx(&confession_title, Some("confession_title"))?;

    let body = req.body.trim();
    if body.is_empty() {
        return Err(AppError::validation_field(
            "body",
            "Please write a confession before publishing.",
        ));
    }
    validate_no_doxx(body, Some("body"))?;

    let mut first_letter_clue: Option<String> = None;
    let mut branch_clue: Option<String> = None;
    let mut custom_clues: Option<Vec<String>> = None;
    let mut feed_clues: Vec<String> = Vec::new();

    if !req.post_without_clues {
        if let Some(raw_custom) = req.custom_clues {
            let mut cleaned = Vec::new();
            for c in raw_custom {
                let t = c.trim();
                if !t.is_empty() {
                    validate_no_doxx(t, Some("custom_clues"))?;
                    cleaned.push(t.to_string());
                }
            }
            feed_clues = cleaned.clone();
            custom_clues = Some(cleaned);
        } else {
            let letter = req
                .first_letter_clue
                .as_deref()
                .unwrap_or("")
                .trim()
                .chars()
                .find(|c| c.is_ascii_alphabetic())
                .map(|c| c.to_ascii_uppercase().to_string());
            let branch = req
                .branch_clue
                .as_deref()
                .map(|s| s.trim().to_uppercase())
                .filter(|s| !s.is_empty());

            if let Some(ref l) = letter {
                feed_clues.push(format!("Starts with: {l}"));
            }
            if let Some(ref b) = branch {
                validate_no_doxx(b, Some("branch_clue"))?;
                feed_clues.push(format!("Branch: {b}"));
            }
            first_letter_clue = letter;
            branch_clue = branch;
        }
    }

    let mut tx = state.db.begin().await?;

    // Serialize concurrent submissions per user so parallel requests cannot bypass the daily cap.
    let lock_key = format!("confession_rate_limit:{}", auth.user_id);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(&lock_key)
        .execute(&mut *tx)
        .await?;

    // Index-only scan capped at CONFESSIONS_PER_DAY_LIMIT rows.
    let (recent_count, oldest_in_window): (i64, Option<DateTime<Utc>>) = sqlx::query_as(
        r#"
        SELECT COUNT(*)::bigint, MIN(created_at)
        FROM (
            SELECT created_at
            FROM confession_rate_events
            WHERE user_id = $1
              AND created_at > NOW() - make_interval(hours => $2)
            ORDER BY created_at DESC
            LIMIT $3
        ) recent
        "#,
    )
    .bind(auth.user_id)
    .bind(CONFESSION_RATE_WINDOW_HOURS as i32)
    .bind(CONFESSIONS_PER_DAY_LIMIT)
    .fetch_one(&mut *tx)
    .await?;

    if recent_count >= CONFESSIONS_PER_DAY_LIMIT {
        let wait_msg = oldest_in_window
            .map(|oldest| format!(" Try again in {}.", format_retry_wait(oldest, Utc::now())))
            .unwrap_or_else(|| " Please try again later.".to_string());
        return Err(AppError::RateLimited(format!(
            "Daily confession limit ({CONFESSIONS_PER_DAY_LIMIT}) reached.{wait_msg}"
        )));
    }

    sqlx::query("UPDATE confessions SET is_featured = FALSE WHERE is_featured = TRUE")
        .execute(&mut *tx)
        .await?;

    let conf_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO confessions (
            author_id, confession_title, body, first_letter_clue, branch_clue,
            custom_clues, post_without_clues, is_featured
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, TRUE)
        RETURNING id
        "#,
    )
    .bind(auth.user_id)
    .bind(&confession_title)
    .bind(body)
    .bind(&first_letter_clue)
    .bind(&branch_clue)
    .bind(&custom_clues)
    .bind(req.post_without_clues)
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query("INSERT INTO confession_rate_events (user_id, created_at) VALUES ($1, NOW())")
        .bind(auth.user_id)
        .execute(&mut *tx)
        .await?;

    let conf_row: ConfessionRow = sqlx::query_as(
        r#"
        SELECT
            c.id, c.number, c.confession_title, c.body, c.first_letter_clue, c.branch_clue,
            c.custom_clues, c.post_without_clues, c.score, c.guess_count,
            c.is_featured, c.created_at,
            c.author_id, u.gender AS author_gender
        FROM confessions c
        JOIN users u ON u.id = c.author_id
        WHERE c.id = $1
        "#,
    )
    .bind(conf_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_all_content();

    let feed_post = FeedPostDto {
        id: conf_row.id,
        kind: "guessWho".to_string(),
        author_handle: "@anonymous".to_string(),
        author_badge: None,
        avatar_emoji: None,
        gender_label: conf_row
            .author_gender
            .as_deref()
            .map(str::trim)
            .filter(|g| !g.is_empty())
            .map(str::to_string),
        time_ago: format_time_ago(conf_row.created_at),
        title: conf_row.confession_title.clone(),
        body: conf_row.body.clone(),
        score: conf_row.score,
        user_vote: "none",
        comment_count: conf_row.guess_count,
        is_bookmarked: false,
        image_url: None,
        image_urls: Vec::new(),
        audience: "campus".to_string(),
        is_anon: true,
        clues: feed_clues,
        guesses_remaining: conf_row.guess_count,
        guess_count: conf_row.guess_count,
        target_confession_id: Some(conf_row.id),
        audio_media_id: None,
        audio_url: None,
        voice_mask: None,
        audio_duration_label: None,
        waveform_bars: Vec::new(),
        tags: confession_tags(conf_row.number, &conf_row.confession_title),
        poll: None,
    };

    let confession = map_confession_dto(conf_row, Vec::new());

    Ok((
        StatusCode::CREATED,
        Json(CreateConfessionResponse {
            confession,
            feed_post,
        }),
    ))
}

#[derive(Debug, Serialize)]
struct GuessesPageResponse {
    confession_id: Uuid,
    guess_count: i32,
    items: Vec<ConfessionGuessDto>,
    next_cursor: Option<String>,
}

async fn list_guesses(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(confession_id): Path<Uuid>,
    Query(q): Query<PaginationQuery>,
) -> AppResult<Json<GuessesPageResponse>> {
    let guess_count: Option<i32> = sqlx::query_scalar(
        "SELECT guess_count FROM confessions WHERE id = $1 AND NOT is_hidden",
    )
    .bind(confession_id)
    .fetch_optional(&state.db)
    .await?;

    let Some(guess_count) = guess_count else {
        return Err(AppError::NotFound("Confession not found.".to_string()));
    };

    let limit = clamp_limit(q.limit, 30, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<GuessRow> = sqlx::query_as(
        r#"
        SELECT id, confession_id, alias_number, guess_text, created_at
        FROM confession_guesses
        WHERE confession_id = $1
          AND (NOT $2 OR (created_at, id) < ($3, $4))
        ORDER BY created_at DESC, id DESC
        LIMIT $5
        "#,
    )
    .bind(confession_id)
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
        .map(|g| ConfessionGuessDto {
            id: g.id,
            alias: format!("#Alias{}", g.alias_number),
            guess_text: g.guess_text,
            time_ago: format_time_ago(g.created_at),
        })
        .collect();

    Ok(Json(GuessesPageResponse {
        confession_id,
        guess_count,
        items,
        next_cursor,
    }))
}

#[derive(Debug, Deserialize)]
struct ReportConfessionRequest {
    reason: String,
    #[serde(default)]
    details: Option<String>,
}

async fn report_confession(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(confession_id): Path<Uuid>,
    Json(req): Json<ReportConfessionRequest>,
) -> AppResult<Json<ReportResponse>> {
    let reason = validate_report_reason(&req.reason)?;

    let title: Option<String> = sqlx::query_scalar(
        "SELECT COALESCE(NULLIF(TRIM(confession_title), ''), '#' || number::text) FROM confessions WHERE id = $1",
    )
    .bind(confession_id)
    .fetch_optional(&state.db)
    .await?;

    let Some(title) = title else {
        return Err(AppError::NotFound("Confession not found.".to_string()));
    };

    let resp = submit_content_report(
        &state,
        auth.user_id,
        confession_id,
        true,
        &title,
        reason,
        req.details.as_deref(),
    )
    .await?;

    Ok(Json(resp))
}

#[derive(Debug, Deserialize)]
struct CreateGuessRequest {
    guess_text: String,
}

#[derive(Debug, Serialize)]
struct CreateGuessResponse {
    guess: ConfessionGuessDto,
    guess_count: i32,
}

async fn create_guess(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(confession_id): Path<Uuid>,
    Json(req): Json<CreateGuessRequest>,
) -> AppResult<(StatusCode, Json<CreateGuessResponse>)> {
    let guess_text = req.guess_text.trim();
    if guess_text.is_empty() {
        return Err(AppError::validation_field(
            "guess_text",
            "Enter a guess before sending.",
        ));
    }
    validate_no_doxx(guess_text, Some("guess_text"))?;

    let mut tx = state.db.begin().await?;

    let conf_author_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT author_id FROM confessions WHERE id = $1 AND NOT is_hidden FOR UPDATE",
    )
    .bind(confession_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(conf_author_id) = conf_author_id else {
        return Err(AppError::NotFound("Confession not found.".to_string()));
    };

    // Assign or retrieve rotating per-confession #AliasXX
    let existing_alias: Option<i32> = sqlx::query_scalar(
        "SELECT alias_number FROM confession_aliases WHERE confession_id = $1 AND user_id = $2",
    )
    .bind(confession_id)
    .bind(auth.user_id)
    .fetch_optional(&mut *tx)
    .await?;

    let alias_number = if let Some(num) = existing_alias {
        num
    } else {
        let mut assigned: Option<i32> = None;
        for attempt in 0..32 {
            let candidate = {
                let mut rng = rand::thread_rng();
                if attempt < 20 {
                    rng.gen_range(10..=99)
                } else {
                    rng.gen_range(100..=999)
                }
            };
            let inserted: Option<i32> = sqlx::query_scalar(
                r#"
                INSERT INTO confession_aliases (confession_id, user_id, alias_number)
                VALUES ($1, $2, $3)
                ON CONFLICT DO NOTHING
                RETURNING alias_number
                "#,
            )
            .bind(confession_id)
            .bind(auth.user_id)
            .bind(candidate)
            .fetch_optional(&mut *tx)
            .await?;

            if let Some(num) = inserted {
                assigned = Some(num);
                break;
            }
        }
        assigned.ok_or_else(|| AppError::Internal("Failed to assign confession alias".into()))?
    };

    let guess_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO confession_guesses (confession_id, author_id, alias_number, guess_text)
        VALUES ($1, $2, $3, $4)
        RETURNING id
        "#,
    )
    .bind(confession_id)
    .bind(auth.user_id)
    .bind(alias_number)
    .bind(guess_text)
    .fetch_one(&mut *tx)
    .await?;

    let guess_count: i32 = sqlx::query_scalar(
        "UPDATE confessions SET guess_count = guess_count + 1 WHERE id = $1 RETURNING guess_count",
    )
    .bind(confession_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    state.hot_cache.invalidate_confessions();
    state.hot_cache.invalidate_feeds();

    if conf_author_id != auth.user_id {
        let preview: String = guess_text.chars().take(70).collect();
        let _ = enqueue_fcm_push(
            &state.db,
            &state.notif_notify,
            FcmPushRequest {
                recipient_user_id: conf_author_id,
                category: "confession_guess".to_string(),
                channel_id: "confessions".to_string(),
                title: format!("New guess from #Alias{alias_number}"),
                body: preview,
                route: format!("/confessions/{confession_id}/guesses"),
                entity_id: Some(confession_id.to_string()),
                chat_id: None,
                run_at: None,
            },
        )
        .await;
    }

    Ok((
        StatusCode::CREATED,
        Json(CreateGuessResponse {
            guess: ConfessionGuessDto {
                id: guess_id,
                alias: format!("#Alias{alias_number}"),
                guess_text: guess_text.to_string(),
                time_ago: "Just now".to_string(),
            },
            guess_count,
        }),
    ))
}

fn confession_tags(number: i32, confession_title: &str) -> Vec<String> {
    let num_tag = format!("#{number}");
    if confession_title.eq_ignore_ascii_case("guess who") {
        vec![num_tag, "#GuessWho".to_string(), "#Confessions".to_string()]
    } else if confession_title.eq_ignore_ascii_case("ngl") {
        vec![num_tag, "#NGL".to_string(), "#Confessions".to_string()]
    } else {
        vec![num_tag, "#Confessions".to_string()]
    }
}

fn map_confession_dto(r: ConfessionRow, guesses: Vec<ConfessionGuessDto>) -> ConfessionItemDto {
    let gender_label = r
        .author_gender
        .as_deref()
        .map(str::trim)
        .filter(|g| !g.is_empty())
        .unwrap_or("Anonymous")
        .to_string();
    ConfessionItemDto {
        id: r.id,
        number: r.number,
        confession_title: r.confession_title,
        gender_label,
        time_ago: format_time_ago(r.created_at),
        body: r.body,
        first_letter_clue: r.first_letter_clue.unwrap_or_default(),
        branch_clue: r.branch_clue.unwrap_or_default(),
        custom_clues: r.custom_clues,
        post_without_clues: r.post_without_clues,
        guess_count: r.guess_count,
        guesses,
        is_featured: r.is_featured,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_confessions_page_patches_only_target_author_gender() {
        let author = Uuid::from_u128(1);
        let other = Uuid::from_u128(2);

        let mut page = CachedConfessionsPage {
            entries: vec![
                CachedConfessionEntry {
                    row: ConfessionRow {
                        id: Uuid::from_u128(10),
                        number: 1,
                        confession_title: "Midnight chai".to_string(),
                        body: "Confession 1".to_string(),
                        first_letter_clue: None,
                        branch_clue: None,
                        custom_clues: None,
                        post_without_clues: true,
                        score: 0,
                        guess_count: 0,
                        is_featured: true,
                        created_at: Utc::now(),
                        author_id: author,
                        author_gender: None,
                    },
                    guesses: Vec::new(),
                },
                CachedConfessionEntry {
                    row: ConfessionRow {
                        id: Uuid::from_u128(20),
                        number: 2,
                        confession_title: "NGL".to_string(),
                        body: "Confession 2".to_string(),
                        first_letter_clue: None,
                        branch_clue: None,
                        custom_clues: None,
                        post_without_clues: true,
                        score: 0,
                        guess_count: 0,
                        is_featured: false,
                        created_at: Utc::now(),
                        author_id: other,
                        author_gender: Some("Male".to_string()),
                    },
                    guesses: Vec::new(),
                },
            ],
        };

        page.apply_author_patch(
            author,
            &AuthorPatch {
                handle: Some("alice_2".to_string()),
                avatar_emoji: Some("🌙".to_string()),
                gender: Some("Female".to_string()),
            },
        );
        assert_eq!(page.entries[0].row.author_gender.as_deref(), Some("Female"));
        assert_eq!(page.entries[1].row.author_gender.as_deref(), Some("Male"));
    }

    #[test]
    fn confession_title_request_and_dto_map_cleanly() {
        let minimal: CreateConfessionRequest =
            serde_json::from_str(r#"{"body":"Hello"}"#).unwrap();
        assert_eq!(minimal.confession_title, None);

        let with_title: CreateConfessionRequest =
            serde_json::from_str(r#"{"confession_title":"NGL","body":"Hello"}"#).unwrap();
        assert_eq!(with_title.confession_title.as_deref(), Some("NGL"));

        let dto = map_confession_dto(
            ConfessionRow {
                id: Uuid::nil(),
                number: 7,
                confession_title: "Guess Who".to_string(),
                body: "Hello".to_string(),
                first_letter_clue: None,
                branch_clue: None,
                custom_clues: None,
                post_without_clues: true,
                score: 0,
                guess_count: 0,
                is_featured: true,
                created_at: Utc::now(),
                author_id: Uuid::from_u128(1),
                author_gender: None,
            },
            Vec::new(),
        );
        assert_eq!(dto.number, 7);
        assert_eq!(dto.confession_title, "Guess Who");
        let val = serde_json::to_value(&dto).unwrap();
        assert!(val.get("author_handle").is_none());
        assert!(val.get("avatar_emoji").is_none());
        assert_eq!(
            confession_tags(7, "Guess Who"),
            vec![
                "#7".to_string(),
                "#GuessWho".to_string(),
                "#Confessions".to_string()
            ]
        );
        assert_eq!(
            confession_tags(8, "NGL"),
            vec!["#8".to_string(), "#NGL".to_string(), "#Confessions".to_string()]
        );
        assert_eq!(
            confession_tags(9, "Late night thoughts"),
            vec!["#9".to_string(), "#Confessions".to_string()]
        );
    }

    #[test]
    fn format_retry_wait_handles_hours_minutes_and_rounding() {
        let now = Utc::now();
        assert_eq!(
            format_retry_wait(now - chrono::Duration::hours(20), now),
            "4h"
        );
        assert_eq!(
            format_retry_wait(
                now - chrono::Duration::hours(19) - chrono::Duration::minutes(30),
                now
            ),
            "4h 30m"
        );
        assert_eq!(
            format_retry_wait(
                now - chrono::Duration::hours(23) - chrono::Duration::minutes(45),
                now
            ),
            "15m"
        );
        assert_eq!(
            format_retry_wait(now - chrono::Duration::hours(25), now),
            "1m"
        );
    }
}
