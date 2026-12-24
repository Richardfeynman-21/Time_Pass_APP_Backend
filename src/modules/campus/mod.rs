mod map;

use axum::{
    extract::{Path, Query, State},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    modules::notifications::{enqueue_fcm_push, FcmPushRequest},
    pagination::{clamp_limit, Cursor},
    state::AppState,
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/campus/events", get(list_events))
        .route(
            "/campus/events/{event_id}/reminder",
            post(add_event_reminder).delete(remove_event_reminder),
        )
        .route("/campus/opportunities", get(list_opportunities))
        .route(
            "/campus/opportunities/{opportunity_id}/save",
            post(save_opportunity).delete(unsave_opportunity),
        )
        .route("/campus/alumni/wishlist", post(join_alumni_wishlist))
        .merge(map::router())
}

#[derive(Debug, Deserialize)]
struct PaginationQuery {
    cursor: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, FromRow)]
struct CampusEventRow {
    id: Uuid,
    organizer: String,
    is_verified_organizer: bool,
    category_tag: String,
    status_label: Option<String>,
    date_label: String,
    title: String,
    venue_time_line: String,
    subtitle: Option<String>,
    attendee_count: i32,
    attendee_verb: String,
    cover_image_url: Option<String>,
    headshot_url: Option<String>,
    starts_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct CampusEventDto {
    id: Uuid,
    organizer: String,
    is_verified_organizer: bool,
    category_tag: String,
    status_label: Option<String>,
    date_label: String,
    title: String,
    venue_time_line: String,
    subtitle: Option<String>,
    attendee_count: i32,
    attendee_verb: String,
    cover_image_url: Option<String>,
    headshot_url: Option<String>,
}

#[derive(Debug, Serialize)]
struct EventsListResponse {
    items: Vec<CampusEventDto>,
    reminded_event_ids: Vec<Uuid>,
    priority_event_ids: Vec<Uuid>,
    next_cursor: Option<String>,
}

async fn list_events(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<PaginationQuery>,
) -> AppResult<Json<EventsListResponse>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<CampusEventRow> = sqlx::query_as(
        r#"
        SELECT
            id, organizer, is_verified_organizer, category_tag, status_label,
            date_label, title, venue_time_line, subtitle, attendee_count,
            attendee_verb, cover_image_url, headshot_url, starts_at
        FROM campus_events
        WHERE (NOT $1 OR (starts_at, id) > ($2, $3))
        ORDER BY starts_at ASC, id ASC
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
                created_at: last.starts_at,
                id: last.id,
            }
            .encode()
        })
    } else {
        None
    };

    let reminded_event_ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT event_id FROM event_reminders WHERE user_id = $1")
            .bind(auth.user_id)
            .fetch_all(&state.db)
            .await?;

    let items = trimmed
        .into_iter()
        .map(|e| CampusEventDto {
            id: e.id,
            organizer: e.organizer,
            is_verified_organizer: e.is_verified_organizer,
            category_tag: e.category_tag,
            status_label: e.status_label,
            date_label: e.date_label,
            title: e.title,
            venue_time_line: e.venue_time_line,
            subtitle: e.subtitle,
            attendee_count: e.attendee_count,
            attendee_verb: e.attendee_verb,
            cover_image_url: e.cover_image_url,
            headshot_url: e.headshot_url,
        })
        .collect();

    let priority_event_ids = state.priority_events.get();

    Ok(Json(EventsListResponse {
        items,
        reminded_event_ids,
        priority_event_ids,
        next_cursor,
    }))
}

#[derive(Debug, Serialize)]
struct EventReminderResponse {
    is_reminded: bool,
    attendee_count: i32,
}

async fn add_event_reminder(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(event_id): Path<Uuid>,
) -> AppResult<Json<EventReminderResponse>> {
    let mut tx = state.db.begin().await?;

    let event: Option<(String, String, DateTime<Utc>, i32)> = sqlx::query_as(
        "SELECT title, venue_time_line, starts_at, attendee_count FROM campus_events WHERE id = $1 FOR UPDATE",
    )
    .bind(event_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((title, venue_line, starts_at, mut attendee_count)) = event else {
        return Err(AppError::NotFound("Campus event not found.".to_string()));
    };

    let already: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM event_reminders WHERE event_id = $1 AND user_id = $2)",
    )
    .bind(event_id)
    .bind(auth.user_id)
    .fetch_one(&mut *tx)
    .await?;

    if !already {
        attendee_count = sqlx::query_scalar(
            "UPDATE campus_events SET attendee_count = attendee_count + 1 WHERE id = $1 RETURNING attendee_count",
        )
        .bind(event_id)
        .fetch_one(&mut *tx)
        .await?;

        let remind_at = (starts_at - Duration::minutes(30)).max(Utc::now());
        sqlx::query(
            "INSERT INTO event_reminders (event_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(event_id)
        .bind(auth.user_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        if let Ok(Some(job_id)) = enqueue_fcm_push(
            &state.db,
            &state.notif_notify,
            FcmPushRequest {
                recipient_user_id: auth.user_id,
                category: "campus_event_reminder".to_string(),
                channel_id: "matches".to_string(),
                title: format!("Starting in 30 mins: {title}"),
                body: venue_line,
                route: "/campus".to_string(),
                entity_id: Some(event_id.to_string()),
                chat_id: None,
                run_at: Some(remind_at),
            },
        )
        .await
        {
            let _ = sqlx::query(
                "UPDATE event_reminders SET notification_job_id = $3 WHERE event_id = $1 AND user_id = $2",
            )
            .bind(event_id)
            .bind(auth.user_id)
            .bind(job_id)
            .execute(&state.db)
            .await;
        }
    } else {
        tx.commit().await?;
    }

    Ok(Json(EventReminderResponse {
        is_reminded: true,
        attendee_count,
    }))
}

async fn remove_event_reminder(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(event_id): Path<Uuid>,
) -> AppResult<Json<EventReminderResponse>> {
    let mut tx = state.db.begin().await?;

    let removed_job: Option<Option<Uuid>> = sqlx::query_scalar(
        "DELETE FROM event_reminders WHERE event_id = $1 AND user_id = $2 RETURNING notification_job_id",
    )
    .bind(event_id)
    .bind(auth.user_id)
    .fetch_optional(&mut *tx)
    .await?;

    let attendee_count: Option<i32> = if let Some(job_opt) = removed_job {
        if let Some(job_id) = job_opt {
            sqlx::query(
                "UPDATE notification_jobs SET status = 'cancelled' WHERE id = $1 AND status = 'pending'",
            )
            .bind(job_id)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query_scalar(
            "UPDATE campus_events SET attendee_count = GREATEST(0, attendee_count - 1) WHERE id = $1 RETURNING attendee_count",
        )
        .bind(event_id)
        .fetch_optional(&mut *tx)
        .await?
    } else {
        sqlx::query_scalar("SELECT attendee_count FROM campus_events WHERE id = $1")
            .bind(event_id)
            .fetch_optional(&mut *tx)
            .await?
    };

    let Some(attendee_count) = attendee_count else {
        return Err(AppError::NotFound("Campus event not found.".to_string()));
    };

    tx.commit().await?;

    Ok(Json(EventReminderResponse {
        is_reminded: false,
        attendee_count,
    }))
}

#[derive(Debug, FromRow)]
struct OpportunityRow {
    id: Uuid,
    organization: String,
    role_title: String,
    type_badge: String,
    deadline: String,
    stipend_or_perk: Option<String>,
    eligibility: String,
    description: Option<String>,
    image_url: Option<String>,
    is_verified: bool,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct CampusOpportunityDto {
    id: Uuid,
    organization: String,
    role_title: String,
    type_badge: String,
    deadline: String,
    stipend_or_perk: Option<String>,
    eligibility: String,
    description: Option<String>,
    image_url: Option<String>,
    is_verified: bool,
}

#[derive(Debug, Serialize)]
struct OpportunitiesListResponse {
    items: Vec<CampusOpportunityDto>,
    saved_opportunity_ids: Vec<Uuid>,
    next_cursor: Option<String>,
}

async fn list_opportunities(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<PaginationQuery>,
) -> AppResult<Json<OpportunitiesListResponse>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<OpportunityRow> = sqlx::query_as(
        r#"
        SELECT id, organization, role_title, type_badge, deadline, stipend_or_perk, eligibility, description, image_url, is_verified, created_at
        FROM campus_opportunities
        WHERE (NOT $1 OR (created_at, id) < ($2, $3))
        ORDER BY created_at DESC, id DESC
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

    let saved_opportunity_ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT opportunity_id FROM saved_opportunities WHERE user_id = $1")
            .bind(auth.user_id)
            .fetch_all(&state.db)
            .await?;

    let items = trimmed
        .into_iter()
        .map(|o| CampusOpportunityDto {
            id: o.id,
            organization: o.organization,
            role_title: o.role_title,
            type_badge: o.type_badge,
            deadline: o.deadline,
            stipend_or_perk: o.stipend_or_perk,
            eligibility: o.eligibility,
            description: o.description,
            image_url: o.image_url,
            is_verified: o.is_verified,
        })
        .collect();

    Ok(Json(OpportunitiesListResponse {
        items,
        saved_opportunity_ids,
        next_cursor,
    }))
}

#[derive(Debug, Serialize)]
struct SaveOpportunityResponse {
    is_saved: bool,
}

async fn save_opportunity(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(opportunity_id): Path<Uuid>,
) -> AppResult<Json<SaveOpportunityResponse>> {
    sqlx::query(
        "INSERT INTO saved_opportunities (opportunity_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(opportunity_id)
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;
    Ok(Json(SaveOpportunityResponse { is_saved: true }))
}

async fn unsave_opportunity(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(opportunity_id): Path<Uuid>,
) -> AppResult<Json<SaveOpportunityResponse>> {
    sqlx::query("DELETE FROM saved_opportunities WHERE opportunity_id = $1 AND user_id = $2")
        .bind(opportunity_id)
        .bind(auth.user_id)
        .execute(&state.db)
        .await?;
    Ok(Json(SaveOpportunityResponse { is_saved: false }))
}

#[derive(Debug, Serialize)]
struct AlumniWishlistResponse {
    is_on_wishlist: bool,
}

async fn join_alumni_wishlist(
    auth: AuthUser,
    State(state): State<AppState>,
) -> AppResult<Json<AlumniWishlistResponse>> {
    sqlx::query(
        "INSERT INTO alumni_wishlist (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
    )
    .bind(auth.user_id)
    .execute(&state.db)
    .await?;

    Ok(Json(AlumniWishlistResponse {
        is_on_wishlist: true,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alumni_wishlist_response_matches_contract() {
        let json = serde_json::to_value(AlumniWishlistResponse {
            is_on_wishlist: true,
        })
        .unwrap();
        assert_eq!(json, serde_json::json!({ "is_on_wishlist": true }));
    }
}
