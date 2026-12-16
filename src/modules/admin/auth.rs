use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, patch, post},
    Json, Router,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::FromRow;
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::{
        generate_refresh_token, hash_refresh_token, mint_admin_access_token, AdminUser,
    },
    modules::admin::{hash_password, record_audit_log, verify_password},
    state::AppState,
};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/admin/auth/login", post(admin_login))
        .route("/admin/auth/refresh", post(admin_refresh))
        .route("/admin/auth/logout", post(admin_logout))
        .route("/admin/auth/me", get(admin_me))
        .route("/admin/auth/password", patch(change_password))
        .route("/admin/admins", get(list_admins).post(create_admin))
        .route("/admin/admins/{admin_id}", patch(update_admin))
}

#[derive(Debug, FromRow)]
struct AdminRow {
    id: Uuid,
    email: String,
    name: String,
    password_hash: String,
    role: String,
    is_active: bool,
    last_login_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AdminProfileDto {
    pub id: Uuid,
    pub email: String,
    pub name: String,
    pub role: String,
    pub is_active: bool,
    pub last_login_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

impl From<AdminRow> for AdminProfileDto {
    fn from(r: AdminRow) -> Self {
        Self {
            id: r.id,
            email: r.email,
            name: r.name,
            role: r.role,
            is_active: r.is_active,
            last_login_at: r.last_login_at,
            created_at: r.created_at,
        }
    }
}

#[derive(Debug, Deserialize)]
struct LoginRequest {
    email: String,
    password: String,
}

#[derive(Debug, Serialize)]
struct LoginResponse {
    access_token: String,
    refresh_token: String,
    expires_in_seconds: i64,
    admin: AdminProfileDto,
}

async fn admin_login(
    State(state): State<AppState>,
    Json(req): Json<LoginRequest>,
) -> AppResult<Json<LoginResponse>> {
    let email = req.email.trim().to_lowercase();
    if email.is_empty() || req.password.is_empty() {
        return Err(AppError::validation(
            "Both email and password are required.",
        ));
    }

    let admin: Option<AdminRow> = sqlx::query_as(
        r#"
        SELECT id, email, name, password_hash, role, is_active, last_login_at, created_at
        FROM admins
        WHERE LOWER(email) = $1
        "#,
    )
    .bind(&email)
    .fetch_optional(&state.db)
    .await?;

    let Some(mut admin) = admin else {
        return Err(AppError::Unauthorized(
            "Invalid email or password.".to_string(),
        ));
    };

    if !verify_password(&req.password, &admin.password_hash) {
        return Err(AppError::Unauthorized(
            "Invalid email or password.".to_string(),
        ));
    }

    if !admin.is_active {
        return Err(AppError::Forbidden(
            "Administrator account has been deactivated.".to_string(),
        ));
    }

    let now = Utc::now();
    sqlx::query("UPDATE admins SET last_login_at = $2, updated_at = $2 WHERE id = $1")
        .bind(admin.id)
        .bind(now)
        .execute(&state.db)
        .await?;
    admin.last_login_at = Some(now);

    let access_token = mint_admin_access_token(&state.config, admin.id)?;
    let raw_refresh = generate_refresh_token();
    let token_hash = hash_refresh_token(&raw_refresh);
    let family_id = Uuid::new_v4();
    let expires_at = Utc::now() + Duration::days(state.config.refresh_token_ttl_days.max(1));

    sqlx::query(
        "INSERT INTO admin_refresh_tokens (admin_id, token_hash, family_id, expires_at) VALUES ($1, $2, $3, $4)",
    )
    .bind(admin.id)
    .bind(&token_hash)
    .bind(family_id)
    .bind(expires_at)
    .execute(&state.db)
    .await?;

    Ok(Json(LoginResponse {
        access_token,
        refresh_token: raw_refresh,
        expires_in_seconds: state.config.admin_jwt_access_ttl_seconds.max(60),
        admin: admin.into(),
    }))
}

#[derive(Debug, Deserialize)]
struct RefreshRequest {
    refresh_token: String,
}

#[derive(Debug, Serialize)]
struct RefreshResponse {
    access_token: String,
    refresh_token: String,
    expires_in_seconds: i64,
}

async fn admin_refresh(
    State(state): State<AppState>,
    Json(req): Json<RefreshRequest>,
) -> AppResult<Json<RefreshResponse>> {
    let raw = req.refresh_token.trim();
    if raw.is_empty() {
        return Err(AppError::Unauthorized("Missing refresh_token.".to_string()));
    }
    let token_hash = hash_refresh_token(raw);

    let mut tx = state.db.begin().await?;

    let row: Option<(Uuid, Uuid, Uuid, DateTime<Utc>, Option<DateTime<Utc>>)> = sqlx::query_as(
        r#"
        SELECT id, admin_id, family_id, expires_at, revoked_at
        FROM admin_refresh_tokens
        WHERE token_hash = $1
        FOR UPDATE
        "#,
    )
    .bind(&token_hash)
    .fetch_optional(&mut *tx)
    .await?;

    let Some((token_id, admin_id, family_id, expires_at, revoked_at)) = row else {
        return Err(AppError::Unauthorized("Invalid refresh token.".to_string()));
    };

    if revoked_at.is_some() {
        sqlx::query(
            "UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE family_id = $1 AND revoked_at IS NULL",
        )
        .bind(family_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Err(AppError::Unauthorized(
            "Refresh token reuse detected. Please sign in again.".to_string(),
        ));
    }

    if Utc::now() > expires_at {
        sqlx::query("UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE id = $1")
            .bind(token_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Err(AppError::Unauthorized(
            "Refresh token has expired.".to_string(),
        ));
    }

    let is_active: Option<bool> =
        sqlx::query_scalar("SELECT is_active FROM admins WHERE id = $1")
            .bind(admin_id)
            .fetch_optional(&mut *tx)
            .await?;

    if is_active != Some(true) {
        sqlx::query(
            "UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE admin_id = $1 AND revoked_at IS NULL",
        )
        .bind(admin_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Err(AppError::Forbidden(
            "Administrator account has been deactivated.".to_string(),
        ));
    }

    sqlx::query("UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE id = $1")
        .bind(token_id)
        .execute(&mut *tx)
        .await?;

    let new_raw_refresh = generate_refresh_token();
    let new_hash = hash_refresh_token(&new_raw_refresh);
    let new_expires = Utc::now() + Duration::days(state.config.refresh_token_ttl_days.max(1));

    sqlx::query(
        "INSERT INTO admin_refresh_tokens (admin_id, token_hash, family_id, expires_at) VALUES ($1, $2, $3, $4)",
    )
    .bind(admin_id)
    .bind(&new_hash)
    .bind(family_id)
    .bind(new_expires)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    let access_token = mint_admin_access_token(&state.config, admin_id)?;

    Ok(Json(RefreshResponse {
        access_token,
        refresh_token: new_raw_refresh,
        expires_in_seconds: state.config.admin_jwt_access_ttl_seconds.max(60),
    }))
}

#[derive(Debug, Deserialize)]
struct LogoutRequest {
    #[serde(default)]
    refresh_token: Option<String>,
}

async fn admin_logout(
    admin: AdminUser,
    State(state): State<AppState>,
    body: Option<Json<LogoutRequest>>,
) -> AppResult<StatusCode> {
    if let Some(Json(req)) = body {
        if let Some(rt) = req
            .refresh_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let hash = hash_refresh_token(rt);
            sqlx::query(
                "UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE token_hash = $1 AND admin_id = $2",
            )
            .bind(hash)
            .bind(admin.admin_id)
            .execute(&state.db)
            .await?;
            return Ok(StatusCode::NO_CONTENT);
        }
    }

    sqlx::query(
        "UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE admin_id = $1 AND revoked_at IS NULL",
    )
    .bind(admin.admin_id)
    .execute(&state.db)
    .await?;

    Ok(StatusCode::NO_CONTENT)
}

async fn admin_me(
    admin: AdminUser,
    State(state): State<AppState>,
) -> AppResult<Json<AdminProfileDto>> {
    let row: AdminRow = sqlx::query_as(
        "SELECT id, email, name, password_hash, role, is_active, last_login_at, created_at FROM admins WHERE id = $1",
    )
    .bind(admin.admin_id)
    .fetch_one(&state.db)
    .await?;

    Ok(Json(row.into()))
}

#[derive(Debug, Deserialize)]
struct ChangePasswordRequest {
    current_password: String,
    new_password: String,
}

async fn change_password(
    admin: AdminUser,
    State(state): State<AppState>,
    Json(req): Json<ChangePasswordRequest>,
) -> AppResult<StatusCode> {
    if req.new_password.len() < 8 {
        return Err(AppError::validation_field(
            "new_password",
            "Password must be at least 8 characters.",
        ));
    }

    let current_hash: String =
        sqlx::query_scalar("SELECT password_hash FROM admins WHERE id = $1")
            .bind(admin.admin_id)
            .fetch_one(&state.db)
            .await?;

    if !verify_password(&req.current_password, &current_hash) {
        return Err(AppError::validation_field(
            "current_password",
            "Current password is incorrect.",
        ));
    }

    let new_hash = hash_password(&req.new_password);
    let mut tx = state.db.begin().await?;
    sqlx::query("UPDATE admins SET password_hash = $2, updated_at = NOW() WHERE id = $1")
        .bind(admin.admin_id)
        .bind(&new_hash)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE admin_id = $1 AND revoked_at IS NULL",
    )
    .bind(admin.admin_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize)]
struct AdminListResponse {
    items: Vec<AdminProfileDto>,
}

async fn list_admins(
    admin: AdminUser,
    State(state): State<AppState>,
) -> AppResult<Json<AdminListResponse>> {
    admin.require_super_admin()?;

    let rows: Vec<AdminRow> = sqlx::query_as(
        r#"
        SELECT id, email, name, password_hash, role, is_active, last_login_at, created_at
        FROM admins
        ORDER BY created_at ASC
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    Ok(Json(AdminListResponse {
        items: rows.into_iter().map(Into::into).collect(),
    }))
}

#[derive(Debug, Deserialize)]
struct CreateAdminRequest {
    email: String,
    name: String,
    password: String,
    #[serde(default = "default_admin_role")]
    role: String,
}

fn default_admin_role() -> String {
    "admin".to_string()
}

async fn create_admin(
    admin: AdminUser,
    State(state): State<AppState>,
    Json(req): Json<CreateAdminRequest>,
) -> AppResult<(StatusCode, Json<AdminProfileDto>)> {
    admin.require_super_admin()?;

    let email = req.email.trim().to_lowercase();
    if !email.contains('@') || email.len() < 5 {
        return Err(AppError::validation_field("email", "Valid email is required."));
    }
    let name = req.name.trim();
    if name.is_empty() {
        return Err(AppError::validation_field("name", "Name is required."));
    }
    if req.password.len() < 8 {
        return Err(AppError::validation_field(
            "password",
            "Password must be at least 8 characters.",
        ));
    }
    let role = match req.role.as_str() {
        "admin" | "super_admin" => req.role.as_str(),
        _ => {
            return Err(AppError::validation_field(
                "role",
                "role must be admin or super_admin.",
            ))
        }
    };

    let password_hash = hash_password(&req.password);
    let created: AdminRow = sqlx::query_as(
        r#"
        INSERT INTO admins (email, name, password_hash, role)
        VALUES ($1, $2, $3, $4)
        RETURNING id, email, name, password_hash, role, is_active, last_login_at, created_at
        "#,
    )
    .bind(&email)
    .bind(name)
    .bind(&password_hash)
    .bind(role)
    .fetch_one(&state.db)
    .await?;

    record_audit_log(
        &state.db,
        admin.admin_id,
        "admin.create",
        "admin",
        &created.id.to_string(),
        json!({ "role": created.role }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(created.into())))
}

#[derive(Debug, Deserialize)]
struct UpdateAdminRequest {
    name: Option<String>,
    role: Option<String>,
    is_active: Option<bool>,
}

async fn update_admin(
    admin: AdminUser,
    State(state): State<AppState>,
    Path(target_admin_id): Path<Uuid>,
    Json(req): Json<UpdateAdminRequest>,
) -> AppResult<Json<AdminProfileDto>> {
    admin.require_super_admin()?;

    if target_admin_id == admin.admin_id {
        if req.is_active == Some(false) {
            return Err(AppError::validation_field(
                "is_active",
                "You cannot deactivate your own super-admin account.",
            ));
        }
        if let Some(ref r) = req.role {
            if r != "super_admin" {
                return Err(AppError::validation_field(
                    "role",
                    "You cannot demote your own super-admin account.",
                ));
            }
        }
    }

    if let Some(ref r) = req.role {
        if r != "admin" && r != "super_admin" {
            return Err(AppError::validation_field(
                "role",
                "role must be admin or super_admin.",
            ));
        }
    }

    let clean_name = req.name.as_deref().map(str::trim).map(str::to_string);
    if let Some(ref n) = clean_name {
        if n.is_empty() {
            return Err(AppError::validation_field("name", "Name cannot be empty."));
        }
    }

    let updated: AdminRow = sqlx::query_as(
        r#"
        UPDATE admins
        SET name = COALESCE($2, name),
            role = COALESCE($3, role),
            is_active = COALESCE($4, is_active),
            updated_at = NOW()
        WHERE id = $1
        RETURNING id, email, name, password_hash, role, is_active, last_login_at, created_at
        "#,
    )
    .bind(target_admin_id)
    .bind(clean_name)
    .bind(req.role)
    .bind(req.is_active)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Administrator not found.".to_string()))?;

    if !updated.is_active {
        sqlx::query(
            "UPDATE admin_refresh_tokens SET revoked_at = NOW() WHERE admin_id = $1 AND revoked_at IS NULL",
        )
        .bind(target_admin_id)
        .execute(&state.db)
        .await?;
    }

    record_audit_log(
        &state.db,
        admin.admin_id,
        "admin.update",
        "admin",
        &target_admin_id.to_string(),
        json!({ "role": updated.role, "is_active": updated.is_active }),
    )
    .await;

    Ok(Json(updated.into()))
}
