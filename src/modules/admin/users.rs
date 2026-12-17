use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{delete, get, patch, post},
    Json, Router,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    cache::AuthorPatch,
    error::{AppError, AppResult},
    middleware::auth::AdminUser,
    modules::admin::record_audit_log,
    pagination::{clamp_limit, Cursor, PaginatedResponse},
    state::AppState,
    utils::format_at_handle,
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/admin/dashboard", get(get_dashboard))
        .route("/admin/users", get(list_users))
        .route("/admin/users/pending-gender", get(list_pending_gender_users))
        .route("/admin/users/{user_id}", get(get_user))
        .route("/admin/users/{user_id}/gender", patch(set_user_gender))
        .route("/admin/users/{user_id}/suspend", post(suspend_user))
        .route("/admin/users/{user_id}/unsuspend", post(unsuspend_user))
        .route("/admin/users/{user_id}/block-email", post(block_user_email))
        .route(
            "/admin/blocked-emails",
            get(list_blocked_emails).post(block_email_manual),
        )
        .route("/admin/blocked-emails/{block_id}", delete(unblock_email))
}

#[derive(Debug, Serialize)]
struct DashboardResponse {
    pending_gender_users_count: i64,
    suspended_users_count: i64,
    blocked_emails_count: i64,
    open_reports_count: i64,
    open_support_tickets_count: i64,
    total_posts_count: i64,
    hidden_posts_count: i64,
    total_confessions_count: i64,
    hidden_confessions_count: i64,
    upcoming_events_count: i64,
    active_opportunities_count: i64,
    online_users_count: i64,
}

async fn get_dashboard(
    _admin: AdminUser,
    State(state): State<AppState>,
) -> AppResult<Json<DashboardResponse>> {
    #[derive(Debug, FromRow)]
    struct CountsRow {
        pending_gender_users_count: i64,
        suspended_users_count: i64,
        blocked_emails_count: i64,
        open_reports_count: i64,
        open_support_tickets_count: i64,
        total_posts_count: i64,
        hidden_posts_count: i64,
        total_confessions_count: i64,
        hidden_confessions_count: i64,
        upcoming_events_count: i64,
        active_opportunities_count: i64,
    }

    let c: CountsRow = sqlx::query_as(
        r#"
        SELECT
            (SELECT COUNT(*)::bigint FROM users WHERE NULLIF(BTRIM(gender), '') IS NULL) AS pending_gender_users_count,
            (SELECT COUNT(*)::bigint FROM users WHERE is_suspended AND (suspended_until IS NULL OR suspended_until > NOW())) AS suspended_users_count,
            (SELECT COUNT(*)::bigint FROM blocked_emails) AS blocked_emails_count,
            (SELECT COUNT(*)::bigint FROM moderation_reports WHERE status = 'pending') AS open_reports_count,
            (SELECT COUNT(*)::bigint FROM support_tickets WHERE status IN ('open', 'in_progress')) AS open_support_tickets_count,
            (SELECT COUNT(*)::bigint FROM posts) AS total_posts_count,
            (SELECT COUNT(*)::bigint FROM posts WHERE is_hidden) AS hidden_posts_count,
            (SELECT COUNT(*)::bigint FROM confessions) AS total_confessions_count,
            (SELECT COUNT(*)::bigint FROM confessions WHERE is_hidden) AS hidden_confessions_count,
            (SELECT COUNT(*)::bigint FROM campus_events WHERE starts_at >= NOW()) AS upcoming_events_count,
            (SELECT COUNT(*)::bigint FROM campus_opportunities) AS active_opportunities_count
        "#,
    )
    .fetch_one(&state.db)
    .await?;

    Ok(Json(DashboardResponse {
        pending_gender_users_count: c.pending_gender_users_count,
        suspended_users_count: c.suspended_users_count,
        blocked_emails_count: c.blocked_emails_count,
        open_reports_count: c.open_reports_count,
        open_support_tickets_count: c.open_support_tickets_count,
        total_posts_count: c.total_posts_count,
        hidden_posts_count: c.hidden_posts_count,
        total_confessions_count: c.total_confessions_count,
        hidden_confessions_count: c.hidden_confessions_count,
        upcoming_events_count: c.upcoming_events_count,
        active_opportunities_count: c.active_opportunities_count,
        online_users_count: state.ws_hub.active_users_count(),
    }))
}

#[derive(Debug, FromRow)]
struct AdminUserRow {
    id: Uuid,
    handle: Option<String>,
    gender_verified: bool,
    is_suspended: bool,
    suspended_at: Option<DateTime<Utc>>,
    suspended_until: Option<DateTime<Utc>>,
    suspension_reason: Option<String>,
    is_email_blocked: bool,
    posts_count: i64,
    confessions_count: i64,
    reports_received_count: i64,
    created_at: DateTime<Utc>,
    real_name: Option<String>,
    email: Option<String>,
    roll_no: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AdminUserSummaryDto {
    pub id: Uuid,
    pub handle: Option<String>,
    pub gender_verified: bool,
    pub is_suspended: bool,
    pub suspended_at: Option<DateTime<Utc>>,
    pub suspended_until: Option<DateTime<Utc>>,
    pub suspension_reason: Option<String>,
    pub is_email_blocked: bool,
    pub posts_count: i64,
    pub confessions_count: i64,
    pub reports_received_count: i64,
    pub created_at: DateTime<Utc>,
    /// Strictly NULL once gender is available in DB; populated ONLY while gender is missing.
    pub real_name: Option<String>,
    /// Strictly NULL once gender is available in DB; populated ONLY while gender is missing.
    pub email: Option<String>,
    /// Strictly NULL once gender is available in DB; populated ONLY while gender is missing.
    pub roll_no: Option<String>,
}

impl From<AdminUserRow> for AdminUserSummaryDto {
    fn from(r: AdminUserRow) -> Self {
        let (real_name, email, roll_no) = if r.gender_verified {
            (None, None, None)
        } else {
            (r.real_name, r.email, r.roll_no)
        };
        Self {
            id: r.id,
            handle: r.handle.map(|h| format_at_handle(Some(&h))),
            gender_verified: r.gender_verified,
            is_suspended: r.is_suspended,
            suspended_at: r.suspended_at,
            suspended_until: r.suspended_until,
            suspension_reason: r.suspension_reason,
            is_email_blocked: r.is_email_blocked,
            posts_count: r.posts_count,
            confessions_count: r.confessions_count,
            reports_received_count: r.reports_received_count,
            created_at: r.created_at,
            real_name,
            email,
            roll_no,
        }
    }
}

#[derive(Debug, Deserialize)]
struct ListUsersQuery {
    #[serde(default = "default_all")]
    filter: String,
    q: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

fn default_all() -> String {
    "all".to_string()
}

#[derive(Debug, Deserialize)]
struct PendingGenderQuery {
    q: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

async fn list_users(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<ListUsersQuery>,
) -> AppResult<Json<PaginatedResponse<AdminUserSummaryDto>>> {
    let filter = match q.filter.as_str() {
        "pending_gender" | "suspended" => q.filter.as_str(),
        _ => "all",
    };
    query_admin_users(&state.db, filter, q.q.as_deref(), q.cursor.as_deref(), q.limit).await
}

async fn list_pending_gender_users(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<PendingGenderQuery>,
) -> AppResult<Json<PaginatedResponse<AdminUserSummaryDto>>> {
    query_admin_users(
        &state.db,
        "pending_gender",
        q.q.as_deref(),
        q.cursor.as_deref(),
        q.limit,
    )
    .await
}

async fn query_admin_users(
    db: &PgPool,
    filter: &str,
    search: Option<&str>,
    cursor: Option<&str>,
    raw_limit: Option<i64>,
) -> AppResult<Json<PaginatedResponse<AdminUserSummaryDto>>> {
    let limit = clamp_limit(raw_limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = cursor.map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };
    let like = search
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{s}%"));

    // CRITICAL PRIVACY GATE:
    // 1. real_name, email, roll_no are NULLed in SQL unless gender is missing (NULL/empty).
    // 2. Search `q` only matches real_name/email/roll_no for users whose gender is missing,
    //    preventing search-oracle deanonymization of verified users.
    let rows: Vec<AdminUserRow> = sqlx::query_as(
        r#"
        SELECT
            u.id,
            u.handle,
            (NULLIF(BTRIM(u.gender), '') IS NOT NULL) AS gender_verified,
            (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW())) AS is_suspended,
            u.suspended_at,
            u.suspended_until,
            u.suspension_reason,
            EXISTS(SELECT 1 FROM blocked_emails be WHERE LOWER(be.email) = LOWER(u.email)) AS is_email_blocked,
            (SELECT COUNT(*)::bigint FROM posts p WHERE p.author_id = u.id) AS posts_count,
            (SELECT COUNT(*)::bigint FROM confessions c WHERE c.author_id = u.id) AS confessions_count,
            (SELECT COUNT(*)::bigint FROM moderation_reports mr WHERE mr.target_type = 'user' AND mr.target_id = u.id) AS reports_received_count,
            u.created_at,
            CASE WHEN NULLIF(BTRIM(u.gender), '') IS NULL THEN u.real_name ELSE NULL END AS real_name,
            CASE WHEN NULLIF(BTRIM(u.gender), '') IS NULL THEN u.email ELSE NULL END AS email,
            CASE WHEN NULLIF(BTRIM(u.gender), '') IS NULL THEN u.roll_no ELSE NULL END AS roll_no
        FROM users u
        WHERE (
            $1 = 'all'
            OR ($1 = 'pending_gender' AND NULLIF(BTRIM(u.gender), '') IS NULL)
            OR ($1 = 'suspended' AND u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW()))
        )
        AND (
            $2::text IS NULL
            OR u.id::text ILIKE $2
            OR COALESCE(u.handle, '') ILIKE $2
            OR (
                NULLIF(BTRIM(u.gender), '') IS NULL
                AND (u.real_name ILIKE $2 OR u.email ILIKE $2 OR u.roll_no ILIKE $2)
            )
        )
        AND (NOT $3 OR (u.created_at, u.id) < ($4, $5))
        ORDER BY u.created_at DESC, u.id DESC
        LIMIT $6
        "#,
    )
    .bind(filter)
    .bind(&like)
    .bind(has_cur)
    .bind(c_ts)
    .bind(c_id)
    .bind(fetch_limit)
    .fetch_all(db)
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

async fn get_user(
    _admin: AdminUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
) -> AppResult<Json<AdminUserSummaryDto>> {
    let dto = fetch_admin_user_summary(&state.db, user_id).await?;
    Ok(Json(dto))
}

async fn fetch_admin_user_summary(db: &PgPool, user_id: Uuid) -> AppResult<AdminUserSummaryDto> {
    let row: AdminUserRow = sqlx::query_as(
        r#"
        SELECT
            u.id,
            u.handle,
            (NULLIF(BTRIM(u.gender), '') IS NOT NULL) AS gender_verified,
            (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW())) AS is_suspended,
            u.suspended_at,
            u.suspended_until,
            u.suspension_reason,
            EXISTS(SELECT 1 FROM blocked_emails be WHERE LOWER(be.email) = LOWER(u.email)) AS is_email_blocked,
            (SELECT COUNT(*)::bigint FROM posts p WHERE p.author_id = u.id) AS posts_count,
            (SELECT COUNT(*)::bigint FROM confessions c WHERE c.author_id = u.id) AS confessions_count,
            (SELECT COUNT(*)::bigint FROM moderation_reports mr WHERE mr.target_type = 'user' AND mr.target_id = u.id) AS reports_received_count,
            u.created_at,
            CASE WHEN NULLIF(BTRIM(u.gender), '') IS NULL THEN u.real_name ELSE NULL END AS real_name,
            CASE WHEN NULLIF(BTRIM(u.gender), '') IS NULL THEN u.email ELSE NULL END AS email,
            CASE WHEN NULLIF(BTRIM(u.gender), '') IS NULL THEN u.roll_no ELSE NULL END AS roll_no
        FROM users u
        WHERE u.id = $1
        "#,
    )
    .bind(user_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| AppError::NotFound("User not found.".to_string()))?;

    Ok(row.into())
}

#[derive(Debug, Deserialize)]
struct SetGenderRequest {
    gender: String,
}

async fn set_user_gender(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    Json(req): Json<SetGenderRequest>,
) -> AppResult<Json<AdminUserSummaryDto>> {
    let normalized = normalize_gender(&req.gender).ok_or_else(|| {
        AppError::validation_field("gender", "gender must be Male, Female, or Other.")
    })?;

    let result = sqlx::query("UPDATE users SET gender = $2, updated_at = NOW() WHERE id = $1")
        .bind(user_id)
        .bind(normalized)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("User not found.".to_string()));
    }

    state.hot_cache.patch_author(
        user_id,
        &AuthorPatch {
            gender: Some(normalized.to_string()),
            ..Default::default()
        },
    );

    record_audit_log(
        &state.db,
        admin.admin_id,
        "user.set_gender",
        "user",
        &user_id.to_string(),
        json!({ "gender_set": true }),
    )
    .await;

    // Immediately returns real_name=null, email=null, roll_no=null now that gender is populated.
    let dto = fetch_admin_user_summary(&state.db, user_id).await?;
    Ok(Json(dto))
}

#[derive(Debug, Deserialize)]
struct SuspendUserRequest {
    reason: String,
    #[serde(default)]
    duration_hours: Option<i64>,
    #[serde(default)]
    block_email: bool,
}

async fn suspend_user(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    Json(req): Json<SuspendUserRequest>,
) -> AppResult<Json<AdminUserSummaryDto>> {
    let reason = req.reason.trim();
    if reason.is_empty() {
        return Err(AppError::validation_field(
            "reason",
            "Suspension reason is required.",
        ));
    }

    let suspended_until = match req.duration_hours {
        Some(hours) if hours <= 0 => {
            return Err(AppError::validation_field(
                "duration_hours",
                "duration_hours must be greater than zero.",
            ))
        }
        Some(hours) => Some(Utc::now() + Duration::hours(hours.min(24 * 365 * 5))),
        None => None,
    };

    let mut tx = state.db.begin().await?;

    let user_email: Option<String> = sqlx::query_scalar(
        r#"
        UPDATE users
        SET is_suspended = TRUE,
            suspended_at = NOW(),
            suspended_until = $2,
            suspension_reason = $3,
            suspended_by_admin_id = $4,
            updated_at = NOW()
        WHERE id = $1
        RETURNING email
        "#,
    )
    .bind(user_id)
    .bind(suspended_until)
    .bind(reason)
    .bind(admin.admin_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(email) = user_email else {
        return Err(AppError::NotFound("User not found.".to_string()));
    };

    sqlx::query(
        "UPDATE refresh_tokens SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(user_id)
    .execute(&mut *tx)
    .await?;

    if req.block_email {
        sqlx::query(
            r#"
            INSERT INTO blocked_emails (email, user_id, reason, blocked_by_admin_id)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (LOWER(email)) DO UPDATE SET
                user_id = COALESCE(blocked_emails.user_id, EXCLUDED.user_id),
                reason = CASE WHEN EXCLUDED.reason <> '' THEN EXCLUDED.reason ELSE blocked_emails.reason END,
                blocked_by_admin_id = EXCLUDED.blocked_by_admin_id
            "#,
        )
        .bind(email.trim().to_lowercase())
        .bind(user_id)
        .bind(reason)
        .bind(admin.admin_id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    state.ws_hub.disconnect_user(user_id);

    record_audit_log(
        &state.db,
        admin.admin_id,
        "user.suspend",
        "user",
        &user_id.to_string(),
        json!({
            "duration_hours": req.duration_hours,
            "block_email": req.block_email,
        }),
    )
    .await;

    let dto = fetch_admin_user_summary(&state.db, user_id).await?;
    Ok(Json(dto))
}

async fn unsuspend_user(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
) -> AppResult<Json<AdminUserSummaryDto>> {
    let result = sqlx::query(
        r#"
        UPDATE users
        SET is_suspended = FALSE,
            suspended_at = NULL,
            suspended_until = NULL,
            suspension_reason = NULL,
            suspended_by_admin_id = NULL,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(user_id)
    .execute(&state.db)
    .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("User not found.".to_string()));
    }

    record_audit_log(
        &state.db,
        admin.admin_id,
        "user.unsuspend",
        "user",
        &user_id.to_string(),
        json!({}),
    )
    .await;

    let dto = fetch_admin_user_summary(&state.db, user_id).await?;
    Ok(Json(dto))
}

#[derive(Debug, Deserialize)]
struct BlockUserEmailRequest {
    #[serde(default)]
    reason: String,
}

#[derive(Debug, Serialize)]
struct BlockUserEmailResponse {
    blocked: bool,
    block_id: Uuid,
    user_id: Uuid,
    /// Strictly NULL if user's gender is verified; populated only if gender is missing.
    email: Option<String>,
    is_identity_hidden: bool,
}

async fn block_user_email(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(user_id): Path<Uuid>,
    body: Option<Json<BlockUserEmailRequest>>,
) -> AppResult<Json<BlockUserEmailResponse>> {
    let reason = body
        .map(|b| b.0.reason.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "Blocked by administrator".to_string());

    let mut tx = state.db.begin().await?;

    let row: Option<(String, bool)> = sqlx::query_as(
        "SELECT email, (NULLIF(BTRIM(gender), '') IS NOT NULL) FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((raw_email, gender_verified)) = row else {
        return Err(AppError::NotFound("User not found.".to_string()));
    };

    let block_id: Uuid = sqlx::query_scalar(
        r#"
        INSERT INTO blocked_emails (email, user_id, reason, blocked_by_admin_id)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (LOWER(email)) DO UPDATE SET
            user_id = COALESCE(blocked_emails.user_id, EXCLUDED.user_id),
            reason = EXCLUDED.reason,
            blocked_by_admin_id = EXCLUDED.blocked_by_admin_id
        RETURNING id
        "#,
    )
    .bind(raw_email.trim().to_lowercase())
    .bind(user_id)
    .bind(&reason)
    .bind(admin.admin_id)
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query(
        "UPDATE refresh_tokens SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(user_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    state.ws_hub.disconnect_user(user_id);

    record_audit_log(
        &state.db,
        admin.admin_id,
        "user.block_email",
        "user",
        &user_id.to_string(),
        json!({ "block_id": block_id }),
    )
    .await;

    Ok(Json(BlockUserEmailResponse {
        blocked: true,
        block_id,
        user_id,
        email: if gender_verified { None } else { Some(raw_email) },
        is_identity_hidden: gender_verified,
    }))
}

#[derive(Debug, FromRow)]
struct BlockedEmailRow {
    id: Uuid,
    user_id: Option<Uuid>,
    user_handle: Option<String>,
    email: Option<String>,
    is_identity_hidden: bool,
    reason: String,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct BlockedEmailDto {
    pub id: Uuid,
    pub user_id: Option<Uuid>,
    pub user_handle: Option<String>,
    pub email: Option<String>,
    pub is_identity_hidden: bool,
    pub reason: String,
    pub created_at: DateTime<Utc>,
}

impl From<BlockedEmailRow> for BlockedEmailDto {
    fn from(r: BlockedEmailRow) -> Self {
        Self {
            id: r.id,
            user_id: r.user_id,
            user_handle: r.user_handle.map(|h| format_at_handle(Some(&h))),
            email: if r.is_identity_hidden { None } else { r.email },
            is_identity_hidden: r.is_identity_hidden,
            reason: r.reason,
            created_at: r.created_at,
        }
    }
}

#[derive(Debug, Deserialize)]
struct BlockedEmailsQuery {
    cursor: Option<String>,
    limit: Option<i64>,
}

async fn list_blocked_emails(
    _admin: AdminUser,
    State(state): State<AppState>,
    Query(q): Query<BlockedEmailsQuery>,
) -> AppResult<Json<PaginatedResponse<BlockedEmailDto>>> {
    let limit = clamp_limit(q.limit, 20, 50);
    let fetch_limit = limit + 1;
    let cur = q.cursor.as_deref().map(Cursor::decode).transpose()?;
    let (has_cur, c_ts, c_id) = match cur {
        Some(c) => (true, c.created_at, c.id),
        None => (false, Utc::now(), Uuid::nil()),
    };

    let rows: Vec<BlockedEmailRow> = sqlx::query_as(
        r#"
        SELECT
            be.id,
            be.user_id,
            u.handle AS user_handle,
            CASE
                WHEN be.user_id IS NULL OR NULLIF(BTRIM(u.gender), '') IS NULL THEN be.email
                ELSE NULL
            END AS email,
            (be.user_id IS NOT NULL AND NULLIF(BTRIM(u.gender), '') IS NOT NULL) AS is_identity_hidden,
            be.reason,
            be.created_at
        FROM blocked_emails be
        LEFT JOIN users u ON u.id = be.user_id
        WHERE (NOT $1 OR (be.created_at, be.id) < ($2, $3))
        ORDER BY be.created_at DESC, be.id DESC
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
        items: trimmed.into_iter().map(Into::into).collect(),
        next_cursor,
    }))
}

#[derive(Debug, Deserialize)]
struct ManualBlockEmailRequest {
    email: String,
    #[serde(default)]
    reason: String,
}

async fn block_email_manual(
    admin: AdminUser,
    State(state): State<AppState>,
    Json(req): Json<ManualBlockEmailRequest>,
) -> AppResult<(StatusCode, Json<BlockedEmailDto>)> {
    let email = req.email.trim().to_lowercase();
    if !email.contains('@') || email.len() < 5 {
        return Err(AppError::validation_field(
            "email",
            "Valid email address is required.",
        ));
    }
    let reason = if req.reason.trim().is_empty() {
        "Blocked by administrator".to_string()
    } else {
        req.reason.trim().to_string()
    };

    let mut tx = state.db.begin().await?;

    // Do NOT store or return user_id/handle on manual email blocks so admins cannot probe email->handle mapping.
    let row: (Uuid, DateTime<Utc>) = sqlx::query_as(
        r#"
        INSERT INTO blocked_emails (email, user_id, reason, blocked_by_admin_id)
        VALUES ($1, NULL, $2, $3)
        ON CONFLICT (LOWER(email)) DO UPDATE SET
            reason = EXCLUDED.reason,
            blocked_by_admin_id = EXCLUDED.blocked_by_admin_id
        RETURNING id, created_at
        "#,
    )
    .bind(&email)
    .bind(&reason)
    .bind(admin.admin_id)
    .fetch_one(&mut *tx)
    .await?;

    let matching_user_id: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM users WHERE LOWER(email) = LOWER($1)")
            .bind(&email)
            .fetch_optional(&mut *tx)
            .await?;

    if let Some(uid) = matching_user_id {
        sqlx::query(
            "UPDATE refresh_tokens SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL",
        )
        .bind(uid)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;

    if let Some(uid) = matching_user_id {
        state.ws_hub.disconnect_user(uid);
    }

    record_audit_log(
        &state.db,
        admin.admin_id,
        "blocked_email.create",
        "blocked_email",
        &row.0.to_string(),
        json!({ "source": "manual" }),
    )
    .await;

    Ok((
        StatusCode::CREATED,
        Json(BlockedEmailDto {
            id: row.0,
            user_id: None,
            user_handle: None,
            email: Some(email),
            is_identity_hidden: false,
            reason,
            created_at: row.1,
        }),
    ))
}

async fn unblock_email(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(block_id): Path<Uuid>,
) -> AppResult<StatusCode> {
    let result = sqlx::query("DELETE FROM blocked_emails WHERE id = $1")
        .bind(block_id)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Blocked email entry not found.".to_string()));
    }

    record_audit_log(
        &state.db,
        admin.admin_id,
        "blocked_email.delete",
        "blocked_email",
        &block_id.to_string(),
        json!({}),
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

pub fn normalize_gender(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "male" | "m" | "boy" => Some("Male"),
        "female" | "f" | "girl" => Some("Female"),
        "other" | "non-binary" | "nonbinary" => Some("Other"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_gender_accepts_expected_values() {
        assert_eq!(normalize_gender("male"), Some("Male"));
        assert_eq!(normalize_gender("FEMALE"), Some("Female"));
        assert_eq!(normalize_gender("Other"), Some("Other"));
        assert_eq!(normalize_gender("unknown"), None);
    }

    #[test]
    fn admin_user_dto_redacts_pii_when_gender_verified() {
        let row = AdminUserRow {
            id: Uuid::new_v4(),
            handle: Some("silent_owl".to_string()),
            gender_verified: true,
            is_suspended: false,
            suspended_at: None,
            suspended_until: None,
            suspension_reason: None,
            is_email_blocked: false,
            posts_count: 2,
            confessions_count: 1,
            reports_received_count: 0,
            created_at: Utc::now(),
            real_name: Some("Leak Test".to_string()),
            email: Some("leak@student.nitw.ac.in".to_string()),
            roll_no: Some("25ECB0B08".to_string()),
        };
        let dto: AdminUserSummaryDto = row.into();
        assert!(dto.real_name.is_none());
        assert!(dto.email.is_none());
        assert!(dto.roll_no.is_none());
    }

    #[test]
    fn admin_user_dto_shows_pii_when_gender_missing() {
        let row = AdminUserRow {
            id: Uuid::new_v4(),
            handle: None,
            gender_verified: false,
            is_suspended: false,
            suspended_at: None,
            suspended_until: None,
            suspension_reason: None,
            is_email_blocked: false,
            posts_count: 0,
            confessions_count: 0,
            reports_received_count: 0,
            created_at: Utc::now(),
            real_name: Some("Pending Student".to_string()),
            email: Some("ab25cs001@student.nitw.ac.in".to_string()),
            roll_no: Some("25CS001".to_string()),
        };
        let dto: AdminUserSummaryDto = row.into();
        assert_eq!(dto.real_name.as_deref(), Some("Pending Student"));
        assert_eq!(dto.email.as_deref(), Some("ab25cs001@student.nitw.ac.in"));
        assert_eq!(dto.roll_no.as_deref(), Some("25CS001"));
    }
}
