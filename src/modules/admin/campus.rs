use std::time::Duration;

use aws_sdk_s3::{presigning::PresigningConfig, primitives::ByteStream};
use axum::{
    extract::{Multipart, Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post, put},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    cache::PriorityEventsStore,
    error::{AppError, AppResult},
    middleware::auth::AdminUser,
    modules::{
        admin::record_audit_log,
        media::{
            build_public_url, resolve_server_base_url, sign_local_upload, write_local_media_file,
        },
    },
    pagination::{clamp_limit, Cursor, PaginatedResponse},
    state::AppState,
};

const MAX_ADMIN_IMAGE_BYTES: usize = 5 * 1024 * 1024; // 5 MB

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/admin/campus/events", get(list_events).post(create_event))
        .route("/admin/campus/events/priority", put(set_priority_events))
        .route(
            "/admin/campus/events/{event_id}",
            get(get_event).patch(update_event).delete(delete_event),
        )
        .route(
            "/admin/campus/opportunities",
            get(list_opportunities).post(create_opportunity),
        )
        .route(
            "/admin/campus/opportunities/{opportunity_id}",
            get(get_opportunity)
                .patch(update_opportunity)
                .delete(delete_opportunity),
        )
        .route(
            "/admin/campus/opportunities/{opportunity_id}/image",
            post(upload_opportunity_image),
        )
        .route("/admin/media/upload", post(upload_admin_image))
        .route("/admin/media/presign", post(presign_admin_image))
}

#[derive(Debug, Deserialize)]
struct ListEventsQuery {
    #[serde(default)]
    upcoming_only: bool,
    q: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct AdminCampusEventDto {
    pub id: Uuid,
    pub organizer: String,
    pub is_verified_organizer: bool,
    pub category_tag: String,
    pub status_label: Option<String>,
    pub date_label: String,
    pub title: String,
    pub venue_time_line: String,
    pub subtitle: Option<String>,
    pub attendee_count: i32,
    pub attendee_verb: String,
    pub cover_image_url: Option<String>,
    pub headshot_url: Option<String>,
    pub starts_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct AdminEventsListResponse {
    items: Vec<AdminCampusEventDto>,
    priority_event_ids: Vec<Uuid>,
    next_cursor: Option<String>,
}

async fn list_events(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<ListEventsQuery>,
) -> AppResult<Json<AdminEventsListResponse>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let like = q
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{s}%"));

    let rows: Vec<AdminCampusEventDto> = sqlx::query_as(
        r#"
        SELECT
            id, organizer, is_verified_organizer, category_tag, status_label,
            date_label, title, venue_time_line, subtitle, attendee_count,
            attendee_verb, cover_image_url, headshot_url, starts_at, created_at
        FROM campus_events
        WHERE (NOT $1 OR starts_at >= NOW())
          AND ($2::text IS NULL OR title ILIKE $2 OR organizer ILIKE $2 OR category_tag ILIKE $2)
          AND (NOT $3 OR (starts_at, id) > ($4, $5))
        ORDER BY starts_at ASC, id ASC
        LIMIT $6
        "#,
    )
    .bind(q.upcoming_only)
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
                created_at: last.starts_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    let priority_event_ids = state.priority_events.get();

    Ok(Json(AdminEventsListResponse {
        items: trimmed,
        priority_event_ids,
        next_cursor,
    }))
}

#[derive(Debug, Deserialize)]
struct SetPriorityEventsRequest {
    event_ids: Vec<Uuid>,
}

#[derive(Debug, Serialize)]
struct PriorityEventsResponse {
    priority_event_ids: Vec<Uuid>,
}

async fn set_priority_events(
    admin: AdminUser,
    State(state): State<AppState>,
    Json(req): Json<SetPriorityEventsRequest>,
) -> AppResult<Json<PriorityEventsResponse>> {
    let normalized = PriorityEventsStore::normalize(&req.event_ids)?;

    if !normalized.is_empty() {
        let existing_ids: Vec<Uuid> =
            sqlx::query_scalar("SELECT id FROM campus_events WHERE id = ANY($1)")
                .bind(&normalized)
                .fetch_all(&state.db)
                .await?;

        if existing_ids.len() != normalized.len() {
            let missing: Vec<String> = normalized
                .iter()
                .filter(|id| !existing_ids.contains(id))
                .map(ToString::to_string)
                .collect();
            return Err(AppError::NotFound(format!(
                "Campus event(s) not found: {}",
                missing.join(", ")
            )));
        }
    }

    let priority_event_ids = state.priority_events.set(normalized)?;

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_event.set_priority",
        "campus_event",
        "priority",
        json!({ "event_ids": priority_event_ids }),
    )
    .await;

    Ok(Json(PriorityEventsResponse { priority_event_ids }))
}

#[derive(Debug, Deserialize)]
struct CreateEventRequest {
    organizer: String,
    #[serde(default = "default_true")]
    is_verified_organizer: bool,
    category_tag: String,
    #[serde(default)]
    status_label: Option<String>,
    #[serde(default)]
    date_label: Option<String>,
    title: String,
    venue_time_line: String,
    #[serde(default)]
    subtitle: Option<String>,
    #[serde(default = "default_attendee_verb")]
    attendee_verb: String,
    #[serde(default)]
    cover_image_url: Option<String>,
    #[serde(default)]
    headshot_url: Option<String>,
    starts_at: DateTime<Utc>,
}

fn default_true() -> bool {
    true
}

fn default_attendee_verb() -> String {
    "going".to_string()
}

async fn create_event(
    admin: AdminUser,
    State(state): State<AppState>,
    Json(req): Json<CreateEventRequest>,
) -> AppResult<(StatusCode, Json<AdminCampusEventDto>)> {
    let organizer = require_non_empty(&req.organizer, "organizer")?;
    let category_tag = require_non_empty(&req.category_tag, "category_tag")?;
    let title = require_non_empty(&req.title, "title")?;
    let venue_time_line = require_non_empty(&req.venue_time_line, "venue_time_line")?;
    let attendee_verb = {
        let v = req.attendee_verb.trim();
        if v.is_empty() {
            "going".to_string()
        } else {
            v.to_string()
        }
    };
    let date_label = req
        .date_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| req.starts_at.format("%a · %d %b").to_string().to_uppercase());

    let status_label = clean_optional(req.status_label);
    let subtitle = clean_optional(req.subtitle);
    let cover_image_url = clean_optional(req.cover_image_url);
    let headshot_url = clean_optional(req.headshot_url);

    let event: AdminCampusEventDto = sqlx::query_as(
        r#"
        INSERT INTO campus_events (
            organizer, is_verified_organizer, category_tag, status_label,
            date_label, title, venue_time_line, subtitle, attendee_verb,
            cover_image_url, headshot_url, starts_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        RETURNING
            id, organizer, is_verified_organizer, category_tag, status_label,
            date_label, title, venue_time_line, subtitle, attendee_count,
            attendee_verb, cover_image_url, headshot_url, starts_at, created_at
        "#,
    )
    .bind(&organizer)
    .bind(req.is_verified_organizer)
    .bind(&category_tag)
    .bind(&status_label)
    .bind(&date_label)
    .bind(&title)
    .bind(&venue_time_line)
    .bind(&subtitle)
    .bind(&attendee_verb)
    .bind(&cover_image_url)
    .bind(&headshot_url)
    .bind(req.starts_at)
    .fetch_one(&state.db)
    .await?;

    mark_admin_media_attached(&state.db, &[cover_image_url.as_deref(), headshot_url.as_deref()])
        .await;

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_event.create",
        "campus_event",
        &event.id.to_string(),
        json!({ "title": event.title }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(event)))
}

async fn get_event(
    _admin: AdminUser,
    State(state): State<AppState>,
    Path(event_id): Path<Uuid>,
) -> AppResult<Json<AdminCampusEventDto>> {
    let event: AdminCampusEventDto = sqlx::query_as(
        r#"
        SELECT
            id, organizer, is_verified_organizer, category_tag, status_label,
            date_label, title, venue_time_line, subtitle, attendee_count,
            attendee_verb, cover_image_url, headshot_url, starts_at, created_at
        FROM campus_events
        WHERE id = $1
        "#,
    )
    .bind(event_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Campus event not found.".to_string()))?;

    Ok(Json(event))
}

#[derive(Debug, Deserialize)]
struct UpdateEventRequest {
    organizer: Option<String>,
    is_verified_organizer: Option<bool>,
    category_tag: Option<String>,
    status_label: Option<String>,
    date_label: Option<String>,
    title: Option<String>,
    venue_time_line: Option<String>,
    subtitle: Option<String>,
    attendee_verb: Option<String>,
    cover_image_url: Option<String>,
    headshot_url: Option<String>,
    starts_at: Option<DateTime<Utc>>,
}

async fn update_event(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(event_id): Path<Uuid>,
    Json(req): Json<UpdateEventRequest>,
) -> AppResult<Json<AdminCampusEventDto>> {
    let existing: AdminCampusEventDto = sqlx::query_as(
        r#"
        SELECT
            id, organizer, is_verified_organizer, category_tag, status_label,
            date_label, title, venue_time_line, subtitle, attendee_count,
            attendee_verb, cover_image_url, headshot_url, starts_at, created_at
        FROM campus_events
        WHERE id = $1
        "#,
    )
    .bind(event_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Campus event not found.".to_string()))?;

    let organizer = match req.organizer {
        Some(v) => require_non_empty(&v, "organizer")?,
        None => existing.organizer,
    };
    let category_tag = match req.category_tag {
        Some(v) => require_non_empty(&v, "category_tag")?,
        None => existing.category_tag,
    };
    let date_label = match req.date_label {
        Some(v) => require_non_empty(&v, "date_label")?,
        None => existing.date_label,
    };
    let title = match req.title {
        Some(v) => require_non_empty(&v, "title")?,
        None => existing.title,
    };
    let venue_time_line = match req.venue_time_line {
        Some(v) => require_non_empty(&v, "venue_time_line")?,
        None => existing.venue_time_line,
    };
    let attendee_verb = match req.attendee_verb {
        Some(v) => require_non_empty(&v, "attendee_verb")?,
        None => existing.attendee_verb,
    };

    let status_label = merge_nullable_string(req.status_label, existing.status_label);
    let subtitle = merge_nullable_string(req.subtitle, existing.subtitle);
    let cover_image_url = merge_nullable_string(req.cover_image_url, existing.cover_image_url);
    let headshot_url = merge_nullable_string(req.headshot_url, existing.headshot_url);
    let is_verified_organizer = req
        .is_verified_organizer
        .unwrap_or(existing.is_verified_organizer);
    let starts_at = req.starts_at.unwrap_or(existing.starts_at);

    let updated: AdminCampusEventDto = sqlx::query_as(
        r#"
        UPDATE campus_events
        SET organizer = $2,
            is_verified_organizer = $3,
            category_tag = $4,
            status_label = $5,
            date_label = $6,
            title = $7,
            venue_time_line = $8,
            subtitle = $9,
            attendee_verb = $10,
            cover_image_url = $11,
            headshot_url = $12,
            starts_at = $13
        WHERE id = $1
        RETURNING
            id, organizer, is_verified_organizer, category_tag, status_label,
            date_label, title, venue_time_line, subtitle, attendee_count,
            attendee_verb, cover_image_url, headshot_url, starts_at, created_at
        "#,
    )
    .bind(event_id)
    .bind(&organizer)
    .bind(is_verified_organizer)
    .bind(&category_tag)
    .bind(&status_label)
    .bind(&date_label)
    .bind(&title)
    .bind(&venue_time_line)
    .bind(&subtitle)
    .bind(&attendee_verb)
    .bind(&cover_image_url)
    .bind(&headshot_url)
    .bind(starts_at)
    .fetch_one(&state.db)
    .await?;

    mark_admin_media_attached(&state.db, &[cover_image_url.as_deref(), headshot_url.as_deref()])
        .await;

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_event.update",
        "campus_event",
        &event_id.to_string(),
        json!({ "title": updated.title }),
    )
    .await;

    Ok(Json(updated))
}

async fn delete_event(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(event_id): Path<Uuid>,
) -> AppResult<StatusCode> {
    let mut tx = state.db.begin().await?;

    sqlx::query(
        r#"
        UPDATE notification_jobs
        SET status = 'cancelled'
        WHERE status = 'pending'
          AND id IN (
              SELECT notification_job_id FROM event_reminders
              WHERE event_id = $1 AND notification_job_id IS NOT NULL
          )
        "#,
    )
    .bind(event_id)
    .execute(&mut *tx)
    .await?;

    let result = sqlx::query("DELETE FROM campus_events WHERE id = $1")
        .bind(event_id)
        .execute(&mut *tx)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Campus event not found.".to_string()));
    }

    tx.commit().await?;

    state.priority_events.remove(event_id);

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_event.delete",
        "campus_event",
        &event_id.to_string(),
        json!({}),
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
struct ListOpportunitiesQuery {
    q: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct AdminCampusOpportunityDto {
    pub id: Uuid,
    pub organization: String,
    pub role_title: String,
    pub type_badge: String,
    pub deadline: String,
    pub stipend_or_perk: String,
    pub eligibility: String,
    pub description: Option<String>,
    pub image_url: Option<String>,
    pub is_verified: bool,
    pub saved_count: i64,
    pub created_at: DateTime<Utc>,
}

async fn list_opportunities(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<ListOpportunitiesQuery>,
) -> AppResult<Json<PaginatedResponse<AdminCampusOpportunityDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let like = q
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{s}%"));

    let rows: Vec<AdminCampusOpportunityDto> = sqlx::query_as(
        r#"
        SELECT
            o.id, o.organization, o.role_title, o.type_badge, o.deadline,
            o.stipend_or_perk, o.eligibility, o.description, o.image_url, o.is_verified,
            (SELECT COUNT(*)::bigint FROM saved_opportunities so WHERE so.opportunity_id = o.id) AS saved_count,
            o.created_at
        FROM campus_opportunities o
        WHERE ($1::text IS NULL OR o.organization ILIKE $1 OR o.role_title ILIKE $1 OR o.type_badge ILIKE $1 OR o.description ILIKE $1)
          AND (NOT $2 OR (o.created_at, o.id) < ($3, $4))
        ORDER BY o.created_at DESC, o.id DESC
        LIMIT $5
        "#,
    )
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
        items: trimmed,
        next_cursor,
    }))
}

#[derive(Debug, Deserialize)]
struct CreateOpportunityRequest {
    organization: String,
    role_title: String,
    type_badge: String,
    deadline: String,
    stipend_or_perk: String,
    eligibility: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    image_url: Option<String>,
    #[serde(default = "default_true")]
    is_verified: bool,
}

async fn create_opportunity(
    admin: AdminUser,
    State(state): State<AppState>,
    Json(req): Json<CreateOpportunityRequest>,
) -> AppResult<(StatusCode, Json<AdminCampusOpportunityDto>)> {
    let organization = require_non_empty(&req.organization, "organization")?;
    let role_title = require_non_empty(&req.role_title, "role_title")?;
    let type_badge = require_non_empty(&req.type_badge, "type_badge")?;
    let deadline = require_non_empty(&req.deadline, "deadline")?;
    let stipend_or_perk = require_non_empty(&req.stipend_or_perk, "stipend_or_perk")?;
    let eligibility = require_non_empty(&req.eligibility, "eligibility")?;
    let description = clean_optional(req.description);
    let image_url = clean_optional(req.image_url);

    let opp: AdminCampusOpportunityDto = sqlx::query_as(
        r#"
        INSERT INTO campus_opportunities (
            organization, role_title, type_badge, deadline,
            stipend_or_perk, eligibility, description, image_url, is_verified
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        RETURNING
            id, organization, role_title, type_badge, deadline,
            stipend_or_perk, eligibility, description, image_url, is_verified,
            0::bigint AS saved_count, created_at
        "#,
    )
    .bind(&organization)
    .bind(&role_title)
    .bind(&type_badge)
    .bind(&deadline)
    .bind(&stipend_or_perk)
    .bind(&eligibility)
    .bind(&description)
    .bind(&image_url)
    .bind(req.is_verified)
    .fetch_one(&state.db)
    .await?;

    mark_admin_media_attached(&state.db, &[image_url.as_deref()]).await;

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_opportunity.create",
        "campus_opportunity",
        &opp.id.to_string(),
        json!({ "role_title": opp.role_title, "organization": opp.organization }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(opp)))
}

async fn get_opportunity(
    _admin: AdminUser,
    State(state): State<AppState>,
    Path(opportunity_id): Path<Uuid>,
) -> AppResult<Json<AdminCampusOpportunityDto>> {
    let opp: AdminCampusOpportunityDto = sqlx::query_as(
        r#"
        SELECT
            o.id, o.organization, o.role_title, o.type_badge, o.deadline,
            o.stipend_or_perk, o.eligibility, o.description, o.image_url, o.is_verified,
            (SELECT COUNT(*)::bigint FROM saved_opportunities so WHERE so.opportunity_id = o.id) AS saved_count,
            o.created_at
        FROM campus_opportunities o
        WHERE o.id = $1
        "#,
    )
    .bind(opportunity_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Campus opportunity not found.".to_string()))?;

    Ok(Json(opp))
}

#[derive(Debug, Deserialize)]
struct UpdateOpportunityRequest {
    organization: Option<String>,
    role_title: Option<String>,
    type_badge: Option<String>,
    deadline: Option<String>,
    stipend_or_perk: Option<String>,
    eligibility: Option<String>,
    description: Option<String>,
    image_url: Option<String>,
    is_verified: Option<bool>,
}

async fn update_opportunity(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(opportunity_id): Path<Uuid>,
    Json(req): Json<UpdateOpportunityRequest>,
) -> AppResult<Json<AdminCampusOpportunityDto>> {
    let existing: AdminCampusOpportunityDto = sqlx::query_as(
        r#"
        SELECT
            o.id, o.organization, o.role_title, o.type_badge, o.deadline,
            o.stipend_or_perk, o.eligibility, o.description, o.image_url, o.is_verified,
            (SELECT COUNT(*)::bigint FROM saved_opportunities so WHERE so.opportunity_id = o.id) AS saved_count,
            o.created_at
        FROM campus_opportunities o
        WHERE o.id = $1
        "#,
    )
    .bind(opportunity_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Campus opportunity not found.".to_string()))?;

    let organization = match req.organization {
        Some(v) => require_non_empty(&v, "organization")?,
        None => existing.organization,
    };
    let role_title = match req.role_title {
        Some(v) => require_non_empty(&v, "role_title")?,
        None => existing.role_title,
    };
    let type_badge = match req.type_badge {
        Some(v) => require_non_empty(&v, "type_badge")?,
        None => existing.type_badge,
    };
    let deadline = match req.deadline {
        Some(v) => require_non_empty(&v, "deadline")?,
        None => existing.deadline,
    };
    let stipend_or_perk = match req.stipend_or_perk {
        Some(v) => require_non_empty(&v, "stipend_or_perk")?,
        None => existing.stipend_or_perk,
    };
    let eligibility = match req.eligibility {
        Some(v) => require_non_empty(&v, "eligibility")?,
        None => existing.eligibility,
    };
    let description = merge_nullable_string(req.description, existing.description);
    let image_url = merge_nullable_string(req.image_url, existing.image_url);
    let is_verified = req.is_verified.unwrap_or(existing.is_verified);

    let updated: AdminCampusOpportunityDto = sqlx::query_as(
        r#"
        UPDATE campus_opportunities
        SET organization = $2,
            role_title = $3,
            type_badge = $4,
            deadline = $5,
            stipend_or_perk = $6,
            eligibility = $7,
            description = $8,
            image_url = $9,
            is_verified = $10
        WHERE id = $1
        RETURNING
            id, organization, role_title, type_badge, deadline,
            stipend_or_perk, eligibility, description, image_url, is_verified,
            (SELECT COUNT(*)::bigint FROM saved_opportunities so WHERE so.opportunity_id = campus_opportunities.id) AS saved_count,
            created_at
        "#,
    )
    .bind(opportunity_id)
    .bind(&organization)
    .bind(&role_title)
    .bind(&type_badge)
    .bind(&deadline)
    .bind(&stipend_or_perk)
    .bind(&eligibility)
    .bind(&description)
    .bind(&image_url)
    .bind(is_verified)
    .fetch_one(&state.db)
    .await?;

    mark_admin_media_attached(&state.db, &[image_url.as_deref()]).await;

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_opportunity.update",
        "campus_opportunity",
        &opportunity_id.to_string(),
        json!({ "role_title": updated.role_title }),
    )
    .await;

    Ok(Json(updated))
}

async fn delete_opportunity(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(opportunity_id): Path<Uuid>,
) -> AppResult<StatusCode> {
    let result = sqlx::query("DELETE FROM campus_opportunities WHERE id = $1")
        .bind(opportunity_id)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound(
            "Campus opportunity not found.".to_string(),
        ));
    }

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_opportunity.delete",
        "campus_opportunity",
        &opportunity_id.to_string(),
        json!({}),
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize)]
struct AdminMediaUploadResponse {
    media_id: String,
    public_url: String,
}

#[derive(Debug, Serialize)]
struct OpportunityImageUploadResponse {
    media_id: String,
    public_url: String,
    opportunity: AdminCampusOpportunityDto,
}

async fn upload_opportunity_image(
    admin: AdminUser,
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(opportunity_id): Path<Uuid>,
    multipart: Multipart,
) -> AppResult<Json<OpportunityImageUploadResponse>> {
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM campus_opportunities WHERE id = $1)")
            .bind(opportunity_id)
            .fetch_one(&state.db)
            .await?;
    if !exists {
        return Err(AppError::NotFound(
            "Campus opportunity not found.".to_string(),
        ));
    }

    let uploaded = store_admin_image(&state, admin.admin_id, &headers, multipart).await?;

    let opportunity: AdminCampusOpportunityDto = sqlx::query_as(
        r#"
        UPDATE campus_opportunities
        SET image_url = $2
        WHERE id = $1
        RETURNING
            id, organization, role_title, type_badge, deadline,
            stipend_or_perk, eligibility, description, image_url, is_verified,
            (SELECT COUNT(*)::bigint FROM saved_opportunities so WHERE so.opportunity_id = campus_opportunities.id) AS saved_count,
            created_at
        "#,
    )
    .bind(opportunity_id)
    .bind(&uploaded.public_url)
    .fetch_one(&state.db)
    .await?;

    record_audit_log(
        &state.db,
        admin.admin_id,
        "campus_opportunity.upload_image",
        "campus_opportunity",
        &opportunity_id.to_string(),
        json!({ "media_id": uploaded.media_id, "image_url": uploaded.public_url }),
    )
    .await;

    Ok(Json(OpportunityImageUploadResponse {
        media_id: uploaded.media_id,
        public_url: uploaded.public_url,
        opportunity,
    }))
}

async fn upload_admin_image(
    admin: AdminUser,
    State(state): State<AppState>,
    headers: HeaderMap,
    multipart: Multipart,
) -> AppResult<(StatusCode, Json<AdminMediaUploadResponse>)> {
    let uploaded = store_admin_image(&state, admin.admin_id, &headers, multipart).await?;
    Ok((StatusCode::CREATED, Json(uploaded)))
}

async fn store_admin_image(
    state: &AppState,
    admin_id: Uuid,
    headers: &HeaderMap,
    mut multipart: Multipart,
) -> AppResult<AdminMediaUploadResponse> {
    let mut file_bytes: Option<Vec<u8>> = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::validation(format!("Invalid multipart payload: {e}")))?
    {
        if field.name() == Some("file") {
            let data = field
                .bytes()
                .await
                .map_err(|e| AppError::validation(format!("Failed to read image file: {e}")))?;
            if data.len() > MAX_ADMIN_IMAGE_BYTES {
                return Err(AppError::validation_field(
                    "file",
                    "Image exceeds the 5 MB maximum upload limit.",
                ));
            }
            file_bytes = Some(data.to_vec());
        }
    }

    let bytes = file_bytes
        .filter(|b| !b.is_empty())
        .ok_or_else(|| AppError::validation_field("file", "Image file is required."))?;

    let (content_type, ext) = detect_image_type(&bytes).ok_or_else(|| {
        AppError::validation_field(
            "file",
            "Unsupported image format. Upload JPEG, PNG, or WebP.",
        )
    })?;

    let media_id = format!("adm_{}", Uuid::new_v4().simple());
    let r2_key = format!("campus/{media_id}.{ext}");
    let size_bytes = bytes.len() as i64;

    let public_url = if state.config.is_s3_configured() {
        let url = build_public_url(state, &r2_key);
        state
            .s3
            .put_object()
            .bucket(&state.config.s3_bucket)
            .key(&r2_key)
            .content_type(content_type)
            .body(ByteStream::from(bytes))
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("Failed to upload image to S3/R2: {e}")))?;
        url
    } else {
        write_local_media_file(&state.config.local_media_dir, &r2_key, &bytes).await?;
        let base_url = resolve_server_base_url(state, headers);
        format!("{base_url}/api/v1/media/files/{media_id}")
    };

    sqlx::query(
        r#"
        INSERT INTO media_assets (
            id, user_id, admin_id, purpose, r2_key, public_url, content_type, size_bytes, attached_at
        )
        VALUES ($1, NULL, $2, 'campus_event_image', $3, $4, $5, $6, NOW())
        "#,
    )
    .bind(&media_id)
    .bind(admin_id)
    .bind(&r2_key)
    .bind(&public_url)
    .bind(content_type)
    .bind(size_bytes)
    .execute(&state.db)
    .await?;

    Ok(AdminMediaUploadResponse {
        media_id,
        public_url,
    })
}

#[derive(Debug, Deserialize)]
struct AdminPresignRequest {
    content_type: String,
    size_bytes: i64,
}

#[derive(Debug, Serialize)]
struct AdminPresignResponse {
    media_id: String,
    upload_url: String,
    public_url: String,
}

async fn presign_admin_image(
    admin: AdminUser,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<AdminPresignRequest>,
) -> AppResult<Json<AdminPresignResponse>> {
    if req.size_bytes <= 0 || req.size_bytes > MAX_ADMIN_IMAGE_BYTES as i64 {
        return Err(AppError::validation_field(
            "size_bytes",
            "Image size must be between 1 byte and 5 MB.",
        ));
    }

    let ext = match req.content_type.as_str() {
        "image/jpeg" => "jpg",
        "image/png" => "png",
        "image/webp" => "webp",
        _ => {
            return Err(AppError::validation_field(
                "content_type",
                "Unsupported image MIME type. Use image/jpeg, image/png, or image/webp.",
            ))
        }
    };

    let media_id = format!("adm_{}", Uuid::new_v4().simple());
    let r2_key = format!("campus/{media_id}.{ext}");

    let (upload_url, public_url) = if state.config.is_s3_configured() {
        let public_url = build_public_url(&state, &r2_key);
        let presign_cfg = PresigningConfig::expires_in(Duration::from_secs(600))
            .map_err(|e| AppError::Internal(format!("Presign config error: {e}")))?;
        let presigned = state
            .s3
            .put_object()
            .bucket(&state.config.s3_bucket)
            .key(&r2_key)
            .content_type(&req.content_type)
            .content_length(req.size_bytes)
            .presigned(presign_cfg)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to generate presigned URL: {e}")))?;
        (presigned.uri().to_string(), public_url)
    } else {
        let base_url = resolve_server_base_url(&state, &headers);
        let exp = Utc::now().timestamp() + 600;
        let sig = sign_local_upload(
            &state.config.jwt_secret,
            &media_id,
            exp,
            &req.content_type,
            req.size_bytes,
        );
        (
            format!("{base_url}/api/v1/media/local-upload/{media_id}?exp={exp}&sig={sig}"),
            format!("{base_url}/api/v1/media/files/{media_id}"),
        )
    };

    sqlx::query(
        r#"
        INSERT INTO media_assets (
            id, user_id, admin_id, purpose, r2_key, public_url, content_type, size_bytes
        )
        VALUES ($1, NULL, $2, 'campus_event_image', $3, $4, $5, $6)
        "#,
    )
    .bind(&media_id)
    .bind(admin.admin_id)
    .bind(&r2_key)
    .bind(&public_url)
    .bind(&req.content_type)
    .bind(req.size_bytes)
    .execute(&state.db)
    .await?;

    Ok(Json(AdminPresignResponse {
        media_id,
        upload_url,
        public_url,
    }))
}

async fn mark_admin_media_attached(db: &PgPool, urls: &[Option<&str>]) {
    let clean: Vec<String> = urls
        .iter()
        .flatten()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if clean.is_empty() {
        return;
    }
    let _ = sqlx::query(
        "UPDATE media_assets SET attached_at = NOW() WHERE admin_id IS NOT NULL AND public_url = ANY($1) AND attached_at IS NULL",
    )
    .bind(&clean)
    .execute(db)
    .await;
}

fn require_non_empty(raw: &str, field: &str) -> AppResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Err(AppError::validation_field(
            field,
            format!("{field} cannot be empty."),
        ))
    } else {
        Ok(trimmed.to_string())
    }
}

fn clean_optional(raw: Option<String>) -> Option<String> {
    raw.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn merge_nullable_string(incoming: Option<String>, existing: Option<String>) -> Option<String> {
    match incoming {
        Some(v) => {
            let t = v.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        }
        None => existing,
    }
}

fn detect_image_type(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        return Some(("image/jpeg", "jpg"));
    }
    if bytes.len() >= 8 && bytes.starts_with(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some(("image/png", "png"));
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some(("image/webp", "webp"));
    }
    None
}
