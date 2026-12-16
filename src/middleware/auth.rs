use axum::{
    extract::{FromRef, FromRequestParts},
    http::{header::AUTHORIZATION, request::Parts},
};
use chrono::Utc;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{config::Config, error::AppError, state::AppState};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccessTokenClaims {
    pub sub: Uuid,
    pub iat: usize,
    pub exp: usize,
    #[serde(default)]
    pub typ: Option<String>,
}

pub fn mint_access_token(config: &Config, user_id: Uuid) -> Result<String, AppError> {
    mint_typed_token(config, user_id, "user", config.jwt_access_ttl_seconds)
}

pub fn mint_admin_access_token(config: &Config, admin_id: Uuid) -> Result<String, AppError> {
    mint_typed_token(
        config,
        admin_id,
        "admin",
        config.admin_jwt_access_ttl_seconds,
    )
}

fn mint_typed_token(
    config: &Config,
    sub: Uuid,
    typ: &str,
    ttl_seconds: i64,
) -> Result<String, AppError> {
    let now = Utc::now().timestamp() as usize;
    let exp = now + (ttl_seconds.max(60) as usize);
    let claims = AccessTokenClaims {
        sub,
        iat: now,
        exp,
        typ: Some(typ.to_string()),
    };
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(config.jwt_secret.as_bytes()),
    )
    .map_err(|e| AppError::Internal(format!("Failed to sign JWT: {e}")))
}

pub fn verify_access_token(config: &Config, token: &str) -> Result<AccessTokenClaims, AppError> {
    let mut validation = Validation::default();
    validation.validate_exp = true;
    decode::<AccessTokenClaims>(
        token,
        &DecodingKey::from_secret(config.jwt_secret.as_bytes()),
        &validation,
    )
    .map(|data| data.claims)
    .map_err(|_| AppError::Unauthorized("Invalid or expired access token.".to_string()))
}

pub fn hash_refresh_token(raw_token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_token.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn generate_refresh_token() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 48];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

#[derive(Debug, Clone)]
pub struct AuthUser {
    pub user_id: Uuid,
}

fn extract_bearer_token(parts: &Parts) -> Result<&str, AppError> {
    let auth_header = parts
        .headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| AppError::Unauthorized("Missing Authorization header.".to_string()))?;

    auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| {
            AppError::Unauthorized("Authorization header must use Bearer token.".to_string())
        })
}

impl<S> FromRequestParts<S> for AuthUser
where
    AppState: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let app_state = AppState::from_ref(state);
        let token = extract_bearer_token(parts)?;
        let claims = verify_access_token(&app_state.config, token)?;

        if claims.typ.as_deref() == Some("admin") {
            return Err(AppError::Unauthorized(
                "Administrator token cannot be used on student endpoints.".to_string(),
            ));
        }

        let status: Option<(bool, Option<String>, bool)> = sqlx::query_as(
            r#"
            SELECT
                (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW())) AS is_currently_suspended,
                u.suspension_reason,
                EXISTS(SELECT 1 FROM blocked_emails be WHERE LOWER(be.email) = LOWER(u.email)) AS is_email_blocked
            FROM users u
            WHERE u.id = $1
            "#,
        )
        .bind(claims.sub)
        .fetch_optional(&app_state.db)
        .await?;

        let Some((is_suspended, suspension_reason, is_email_blocked)) = status else {
            return Err(AppError::Unauthorized(
                "Account no longer exists or session invalidated.".to_string(),
            ));
        };

        if is_email_blocked {
            return Err(AppError::Forbidden(
                "This email address has been blocked from accessing Trashly.".to_string(),
            ));
        }

        if is_suspended {
            let msg = match suspension_reason
                .as_deref()
                .map(str::trim)
                .filter(|r| !r.is_empty())
            {
                Some(reason) => format!("Your account has been suspended: {reason}"),
                None => "Your account has been suspended.".to_string(),
            };
            return Err(AppError::Forbidden(msg));
        }

        Ok(Self {
            user_id: claims.sub,
        })
    }
}

#[derive(Debug, Clone)]
pub struct AdminUser {
    pub admin_id: Uuid,
    pub role: String,
}

impl AdminUser {
    pub fn require_super_admin(&self) -> Result<(), AppError> {
        if self.role == "super_admin" {
            Ok(())
        } else {
            Err(AppError::Forbidden(
                "Super-administrator privileges required.".to_string(),
            ))
        }
    }
}

impl<S> FromRequestParts<S> for AdminUser
where
    AppState: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let app_state = AppState::from_ref(state);
        let token = extract_bearer_token(parts)?;
        let claims = verify_access_token(&app_state.config, token)?;

        if claims.typ.as_deref() != Some("admin") {
            return Err(AppError::Forbidden(
                "Administrator privileges required.".to_string(),
            ));
        }

        let row: Option<(String, bool)> =
            sqlx::query_as("SELECT role, is_active FROM admins WHERE id = $1")
                .bind(claims.sub)
                .fetch_optional(&app_state.db)
                .await?;

        let Some((role, is_active)) = row else {
            return Err(AppError::Unauthorized(
                "Administrator account does not exist or session invalidated.".to_string(),
            ));
        };

        if !is_active {
            return Err(AppError::Forbidden(
                "Administrator account has been deactivated.".to_string(),
            ));
        }

        Ok(Self {
            admin_id: claims.sub,
            role,
        })
    }
}
