use std::collections::HashSet;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{Duration, Utc};
use rand::seq::SliceRandom;
use rand::Rng;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    cache::AuthorPatch,
    error::{AppError, AppResult},
    middleware::auth::{
        generate_refresh_token, hash_refresh_token, mint_access_token, AuthUser,
    },
    modules::{
        notifications::enqueue_admin_alert,
        profile::models::{fetch_user_profile, UserProfileResponse, UserRow},
    },
    state::{
        AppState, OAuthSessionRecord, OAuthSessionStatus, VerifiedCampusProfilePayload,
    },
    utils::{extract_roll_no_from_email, is_valid_handle_syntax, normalize_handle_input},
};

const GOOGLE_AUTH_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const GOOGLE_TOKENINFO_URL: &str = "https://oauth2.googleapis.com/tokeninfo";
const GOOGLE_USERINFO_URL: &str = "https://openidconnect.googleapis.com/v1/userinfo";

const OAUTH_SCOPES: [&str; 3] = [
    "openid",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
];

const HANDLE_ADJECTIVES: &[&str] = &[
    "silent", "midnight", "velvet", "neon", "cobalt", "amber", "cosmic", "quantum",
    "lunar", "crimson", "misty", "solar", "astral", "quiet", "rapid", "chill",
];
const HANDLE_NOUNS: &[&str] = &[
    "owl", "spark", "fox", "ghost", "wolf", "raven", "comet", "echo",
    "horizon", "critic", "voyager", "breeze", "shadow", "lantern", "pulse", "pixel",
];

const RESERVED_HANDLES: &[&str] = &[
    "admin",
    "nitw_official",
    "trashly_mod",
    "trashly_official",
    "moderator",
    "support",
    "system",
    "anonymous",
    "staff",
    "nitw",
];

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/auth/google/start", post(start_google_oauth))
        .route("/auth/google/callback", get(google_oauth_callback))
        .route("/auth/session/{session_id}", get(get_oauth_session))
        .route("/auth/me", get(get_me))
        .route("/auth/refresh", post(refresh_tokens))
        .route("/auth/logout", post(logout))
        .route("/users/handles/check", get(check_handle))
        .route("/users/handles/suggestions", get(suggest_handles))
        .route("/users/onboarding", post(complete_onboarding))
}

#[derive(Debug, Serialize)]
struct StartOAuthResponse {
    session_id: String,
    auth_url: String,
    redirect_uri: String,
    requested_scopes: Vec<&'static str>,
    expires_in_seconds: i64,
}

async fn start_google_oauth(
    State(state): State<AppState>,
    _body: Option<Json<Value>>,
) -> AppResult<Json<StartOAuthResponse>> {
    if !state.config.is_google_configured() {
        return Err(AppError::Internal(
            "Google OAuth credentials are not configured.".to_string(),
        ));
    }

    let (code_verifier, code_challenge) = generate_pkce_pair();
    let session_id = Uuid::new_v4().to_string();
    let ttl = state.config.oauth_session_ttl_seconds.max(60);

    let record = OAuthSessionRecord {
        session_id: session_id.clone(),
        code_verifier,
        status: OAuthSessionStatus::Pending,
        user_id: None,
        access_token: None,
        refresh_token: None,
        verified_profile: None,
        error_message: None,
        expires_at: Utc::now() + Duration::seconds(ttl),
    };
    state.oauth_sessions.insert(session_id.clone(), record);

    let scope_str = OAUTH_SCOPES.join(" ");
    let mut params = vec![
        ("client_id", state.config.google_client_id.as_str()),
        ("redirect_uri", state.config.google_redirect_uri.as_str()),
        ("response_type", "code"),
        ("scope", scope_str.as_str()),
        ("state", session_id.as_str()),
        ("code_challenge", code_challenge.as_str()),
        ("code_challenge_method", "S256"),
        ("access_type", "offline"),
        ("prompt", "select_account consent"),
    ];
    if !state.config.google_hd_hint.is_empty() {
        params.push(("hd", state.config.google_hd_hint.as_str()));
    }

    let query = params
        .into_iter()
        .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
        .collect::<Vec<_>>()
        .join("&");

    let auth_url = format!("{GOOGLE_AUTH_URL}?{query}");
    tracing::info!(
        session_id = %session_id,
        redirect_uri = %state.config.google_redirect_uri,
        hd_hint = %state.config.google_hd_hint,
        "Started Google OAuth PKCE session"
    );

    Ok(Json(StartOAuthResponse {
        session_id,
        auth_url,
        redirect_uri: state.config.google_redirect_uri.clone(),
        requested_scopes: OAUTH_SCOPES.to_vec(),
        expires_in_seconds: ttl,
    }))
}

#[derive(Debug, Deserialize)]
pub struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

pub async fn google_oauth_callback(
    State(state): State<AppState>,
    Query(q): Query<CallbackQuery>,
) -> impl IntoResponse {
    let Some(session_id) = q.state.filter(|s| !s.trim().is_empty()) else {
        return (
            StatusCode::BAD_REQUEST,
            Html(render_callback_html(
                "Missing OAuth state",
                "Google did not include the OAuth state parameter.",
                None,
                false,
            )),
        );
    };

    let Some(mut record) = state
        .oauth_sessions
        .get(&session_id)
        .map(|r| r.value().clone())
    else {
        let deep = format!(
            "{}?session_id={}&status=failed",
            state.config.app_callback_scheme,
            urlencoding::encode(&session_id)
        );
        return (
            StatusCode::NOT_FOUND,
            Html(render_callback_html(
                "Session expired or unknown",
                "Please start Google Sign-In again from the Trashly app.",
                Some(&deep),
                false,
            )),
        );
    };

    let deep_link = format!(
        "{}?session_id={}",
        state.config.app_callback_scheme,
        urlencoding::encode(&record.session_id)
    );

    if Utc::now() > record.expires_at {
        record.status = OAuthSessionStatus::Failed;
        record.error_message = Some("OAuth session expired. Please try again.".to_string());
        state.oauth_sessions.insert(session_id, record.clone());
        return (
            StatusCode::GONE,
            Html(render_callback_html(
                "Sign-In Session Expired",
                "Your login session timed out. Return to the app to try again.",
                Some(&deep_link),
                false,
            )),
        );
    }

    if let Some(err) = q.error {
        tracing::warn!(
            session_id = %session_id,
            oauth_error = %err,
            error_description = ?q.error_description,
            "Google OAuth callback returned error"
        );
        let is_cancelled = err == "access_denied";
        record.status = if is_cancelled {
            OAuthSessionStatus::Cancelled
        } else {
            OAuthSessionStatus::Failed
        };
        record.error_message = Some(
            q.error_description
                .unwrap_or_else(|| format!("Google OAuth returned error: {err}")),
        );
        state.oauth_sessions.insert(session_id, record.clone());
        return (
            StatusCode::OK,
            Html(render_callback_html(
                "Google Sign-In Cancelled or Denied",
                record.error_message.as_deref().unwrap_or("Cancelled"),
                Some(&deep_link),
                false,
            )),
        );
    }

    let Some(code) = q.code.filter(|c| !c.trim().is_empty()) else {
        record.status = OAuthSessionStatus::Failed;
        record.error_message = Some("Authorization code missing from Google callback.".to_string());
        state.oauth_sessions.insert(session_id, record.clone());
        return (
            StatusCode::BAD_REQUEST,
            Html(render_callback_html(
                "Missing Authorization Code",
                "Authorization code missing from Google callback.",
                Some(&deep_link),
                false,
            )),
        );
    };

    match complete_google_oauth(&state, &code, &record).await {
        Ok((user_id, access_token, refresh_token, verified_profile)) => {
            tracing::info!(
                session_id = %session_id,
                user_id = %user_id,
                "Google OAuth verification succeeded"
            );
            record.status = OAuthSessionStatus::Completed;
            record.user_id = Some(user_id);
            record.access_token = Some(access_token);
            record.refresh_token = Some(refresh_token);
            record.verified_profile = Some(verified_profile);
            record.error_message = None;
            state.oauth_sessions.insert(session_id, record);

            (
                StatusCode::OK,
                Html(render_callback_html(
                    "Verified Campus Identity",
                    "Authentication complete! Returning to Trashly...",
                    Some(&deep_link),
                    true,
                )),
            )
        }
        Err(msg) => {
            tracing::warn!(
                session_id = %session_id,
                reason = %msg,
                "Google OAuth verification failed"
            );
            record.status = OAuthSessionStatus::Failed;
            record.error_message = Some(msg.clone());
            state.oauth_sessions.insert(session_id, record);

            (
                StatusCode::OK,
                Html(render_callback_html(
                    "Verification Failed",
                    &msg,
                    Some(&deep_link),
                    false,
                )),
            )
        }
    }
}

async fn complete_google_oauth(
    state: &AppState,
    code: &str,
    record: &OAuthSessionRecord,
) -> Result<(Uuid, String, String, VerifiedCampusProfilePayload), String> {
    let token_resp = state
        .http
        .post(GOOGLE_TOKEN_URL)
        .form(&[
            ("code", code),
            ("client_id", state.config.google_client_id.as_str()),
            ("client_secret", state.config.google_client_secret.as_str()),
            ("redirect_uri", state.config.google_redirect_uri.as_str()),
            ("grant_type", "authorization_code"),
            ("code_verifier", record.code_verifier.as_str()),
        ])
        .send()
        .await
        .map_err(|e| format!("Failed to reach Google token endpoint: {e}"))?;

    let token_status = token_resp.status();
    let token_json: Value = token_resp
        .json()
        .await
        .map_err(|e| format!("Invalid Google token response: {e}"))?;
    if !token_status.is_success() {
        let err = token_json
            .get("error_description")
            .or_else(|| token_json.get("error"))
            .and_then(|v| v.as_str())
            .unwrap_or("Token exchange failed");
        return Err(format!("Google token exchange failed: {err}"));
    }

    let google_access_token = token_json
        .get("access_token")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "Google did not return an access_token.".to_string())?;
    let id_token = token_json.get("id_token").and_then(|v| v.as_str());

    let mut claims = Value::Null;
    if let Some(idt) = id_token {
        let info_resp = state
            .http
            .get(GOOGLE_TOKENINFO_URL)
            .query(&[("id_token", idt)])
            .send()
            .await
            .map_err(|e| format!("Google tokeninfo request failed: {e}"))?;
        let info_status = info_resp.status();
        let info_json: Value = info_resp
            .json()
            .await
            .map_err(|e| format!("Invalid Google tokeninfo JSON: {e}"))?;
        if !info_status.is_success() {
            return Err("Google ID token verification failed.".to_string());
        }
        let aud = info_json.get("aud").and_then(|v| v.as_str()).unwrap_or("");
        if !state.config.google_client_id.is_empty() && aud != state.config.google_client_id {
            return Err("Google ID token audience mismatch.".to_string());
        }
        claims = info_json;
    }

    let userinfo_resp = state
        .http
        .get(GOOGLE_USERINFO_URL)
        .bearer_auth(google_access_token)
        .send()
        .await
        .map_err(|e| format!("Google userinfo request failed: {e}"))?;
    if !userinfo_resp.status().is_success() {
        return Err("Failed to fetch Google userinfo.".to_string());
    }
    let userinfo: Value = userinfo_resp
        .json()
        .await
        .map_err(|e| format!("Invalid Google userinfo JSON: {e}"))?;

    let email = claims
        .get("email")
        .or_else(|| userinfo.get("email"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_lowercase();

    let email_verified = parse_bool_claim(
        claims
            .get("email_verified")
            .or_else(|| userinfo.get("email_verified")),
    );

    if !email_verified || !email.contains('@') {
        return Err(format!("Email '{email}' is not verified by Google."));
    }

    let sub = claims
        .get("sub")
        .or_else(|| userinfo.get("sub"))
        .and_then(|v| v.as_str())
        .map(ToString::to_string);
    let real_name = claims
        .get("name")
        .or_else(|| userinfo.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();

    let (local_part, domain) = email.split_once('@').unwrap_or(("", ""));
    let allowed_domain = state.config.allowed_student_domain.to_lowercase();
    let is_nitw_student = domain == allowed_domain;

    if !is_nitw_student {
        return Err(format!(
            "Domain '@{domain}' is not an active NITW student email. Expected '@{allowed_domain}'."
        ));
    }

    let blocked_reason: Option<String> = sqlx::query_scalar(
        "SELECT reason FROM blocked_emails WHERE LOWER(email) = LOWER($1)",
    )
    .bind(&email)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| format!("Failed to check account eligibility: {e}"))?;

    if let Some(reason) = blocked_reason {
        let detail = if reason.trim().is_empty() {
            "This email address has been blocked from accessing Trashly.".to_string()
        } else {
            format!(
                "This email address has been blocked from accessing Trashly: {}",
                reason.trim()
            )
        };
        return Err(detail);
    }

    let batch_suffix = extract_nitw_batch(local_part)
        .unwrap_or_else(|| "Verified Student".to_string());
    let domain_label = format!("@{allowed_domain} · {batch_suffix}");
    let cohort_badge = "Permanently locked".to_string();
    let mode_str = "student";
    let roll_no = extract_roll_no_from_email(&email);
    let resolved_gender = lookup_gender_by_roll_no(&state.db, &roll_no).await;
    let gender_val: Option<&str> = resolved_gender;

    let user: UserRow = sqlx::query_as(
        r#"
        INSERT INTO users (
            google_sub, email, real_name, roll_no, mode, is_nitw_student,
            domain_label, cohort_badge, gender, campus_tag
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'NITW')
        ON CONFLICT (email) DO UPDATE SET
            google_sub = COALESCE(EXCLUDED.google_sub, users.google_sub),
            real_name = CASE WHEN EXCLUDED.real_name <> '' THEN EXCLUDED.real_name ELSE users.real_name END,
            roll_no = CASE WHEN EXCLUDED.roll_no <> '' THEN EXCLUDED.roll_no ELSE users.roll_no END,
            mode = EXCLUDED.mode,
            is_nitw_student = EXCLUDED.is_nitw_student,
            domain_label = EXCLUDED.domain_label,
            cohort_badge = EXCLUDED.cohort_badge,
            gender = COALESCE(EXCLUDED.gender, users.gender),
            last_active_at = NOW(),
            updated_at = NOW()
        RETURNING id, email, real_name, roll_no, mode, is_nitw_student, domain_label, cohort_badge,
                  gender, handle,
                  campus_tag, bio, avatar_emoji, active_deck_id, lead_prompt_label,
                  lead_prompt_answer, second_prompt_label, second_prompt_answer,
                  vibe_chips, show_deck_in_connect, interests,
                  visibility_mode, mutual_reveal_enabled,
                  anonymous_confession_mode, notif_matches, notif_messages,
                  notif_confessions, created_at
        "#,
    )
    .bind(&sub)
    .bind(&email)
    .bind(&real_name)
    .bind(&roll_no)
    .bind(mode_str)
    .bind(is_nitw_student)
    .bind(&domain_label)
    .bind(&cohort_badge)
    .bind(gender_val)
    .fetch_one(&state.db)
    .await
    .map_err(|e| format!("Failed to persist user account: {e}"))?;

    if user.gender.as_deref().map(str::trim).unwrap_or("").is_empty() {
        let display_name = if user.real_name.trim().is_empty() {
            "Unknown Name"
        } else {
            user.real_name.trim()
        };
        let roll_display = if user.roll_no.trim().is_empty() {
            "Unknown Roll"
        } else {
            user.roll_no.trim()
        };
        let _ = enqueue_admin_alert(
            &state.db,
            &state.config,
            &state.notif_notify,
            "gender_verification",
            Some(&format!("gender_verify:{}", user.id)),
            &format!("[Trashly] Gender Verification Needed: {display_name} ({roll_display})"),
            &format!(
                "A student signed in whose roll number was not found in public.boys/public.girls.\n\nUser ID: {}\nName: {}\nEmail: {}\nRoll No: {}\nGender: null\n\nPlease verify and update their gender via the Admin Portal once available.",
                user.id, display_name, user.email, roll_display
            ),
            json!({
                "user_id": user.id,
                "real_name": user.real_name,
                "email": user.email,
                "roll_no": user.roll_no,
                "gender": Value::Null,
            }),
        )
        .await;
    }

    let suspension: Option<(bool, Option<String>)> = sqlx::query_as(
        "SELECT (is_suspended AND (suspended_until IS NULL OR suspended_until > NOW())), suspension_reason FROM users WHERE id = $1",
    )
    .bind(user.id)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| format!("Failed to verify account suspension status: {e}"))?;

    if let Some((true, reason)) = suspension {
        let detail = match reason.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(r) => format!("Your account has been suspended: {r}"),
            None => "Your account has been suspended.".to_string(),
        };
        return Err(detail);
    }

    let access_token = mint_access_token(&state.config, user.id)
        .map_err(|e| e.to_string())?;
    let raw_refresh = generate_refresh_token();
    let refresh_hash = hash_refresh_token(&raw_refresh);
    let family_id = Uuid::new_v4();
    let expires_at = Utc::now() + Duration::days(state.config.refresh_token_ttl_days.max(1));

    sqlx::query(
        "INSERT INTO refresh_tokens (user_id, token_hash, family_id, expires_at) VALUES ($1, $2, $3, $4)",
    )
    .bind(user.id)
    .bind(&refresh_hash)
    .bind(family_id)
    .bind(expires_at)
    .execute(&state.db)
    .await
    .map_err(|e| format!("Failed to store refresh token: {e}"))?;

    let verified_profile = user.to_verified_profile();

    Ok((user.id, access_token, raw_refresh, verified_profile))
}

async fn get_oauth_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> AppResult<Json<Value>> {
    let record = state
        .oauth_sessions
        .get(&session_id)
        .map(|r| r.value().clone())
        .ok_or_else(|| AppError::NotFound("OAuth session not found or expired.".to_string()))?;

    if Utc::now() > record.expires_at && record.status == OAuthSessionStatus::Pending {
        state.oauth_sessions.remove(&session_id);
        return Ok(Json(json!({
            "status": "failed",
            "error_message": "OAuth session timed out. Please try again."
        })));
    }

    match record.status {
        OAuthSessionStatus::Pending => Ok(Json(json!({ "status": "pending" }))),
        OAuthSessionStatus::Failed => Ok(Json(json!({
            "status": "failed",
            "error_message": record.error_message.unwrap_or_else(|| "Google verification failed.".to_string())
        }))),
        OAuthSessionStatus::Cancelled => Ok(Json(json!({
            "status": "cancelled",
            "error_message": record.error_message.unwrap_or_else(|| "Google sign-in was cancelled.".to_string())
        }))),
        OAuthSessionStatus::Completed => {
            let user_id = record
                .user_id
                .ok_or_else(|| AppError::Internal("Completed OAuth session missing user_id".into()))?;
            let user_profile = fetch_user_profile(&state.db, user_id).await?;
            Ok(Json(json!({
                "status": "completed",
                "access_token": record.access_token,
                "refresh_token": record.refresh_token,
                "user": user_profile,
                "verified_profile": record.verified_profile,
            })))
        }
    }
}

#[derive(Debug, Serialize)]
struct AuthMeResponse {
    user: UserProfileResponse,
    verified_profile: VerifiedCampusProfilePayload,
    unread_connect_count: i64,
}

async fn get_me(auth: AuthUser, State(state): State<AppState>) -> AppResult<Json<AuthMeResponse>> {
    let mut user: UserRow = sqlx::query_as(
        r#"
        SELECT id, email, real_name, roll_no, mode, is_nitw_student, domain_label, cohort_badge,
               gender, handle,
               campus_tag, bio, avatar_emoji, active_deck_id, lead_prompt_label,
               lead_prompt_answer, second_prompt_label, second_prompt_answer,
               vibe_chips, show_deck_in_connect, interests,
               visibility_mode, mutual_reveal_enabled,
               anonymous_confession_mode, notif_matches, notif_messages,
               notif_confessions, created_at
        FROM users WHERE id = $1
        "#,
    )
    .bind(auth.user_id)
    .fetch_one(&state.db)
    .await?;

    if user.gender.as_deref().map(str::trim).unwrap_or("").is_empty()
        && !user.roll_no.trim().is_empty()
    {
        if let Some(resolved) = lookup_gender_by_roll_no(&state.db, &user.roll_no).await {
            let _ = sqlx::query(
                "UPDATE users SET gender = $2, updated_at = NOW() WHERE id = $1",
            )
            .bind(user.id)
            .bind(resolved)
            .execute(&state.db)
            .await;
            user.gender = Some(resolved.to_string());
            state.hot_cache.patch_author(
                user.id,
                &AuthorPatch {
                    gender: Some(resolved.to_string()),
                    ..Default::default()
                },
            );
        }
    }

    let counts: (i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            (SELECT COUNT(*) FROM conversations WHERE (user_low_id = $1 AND NOT user_low_deleted) OR (user_high_id = $1 AND NOT user_high_deleted)),
            (SELECT COUNT(*) FROM posts WHERE author_id = $1 AND NOT is_hidden),
            (SELECT COUNT(*) FROM confessions WHERE author_id = $1 AND NOT is_hidden)
        "#,
    )
    .bind(auth.user_id)
    .fetch_one(&state.db)
    .await?;

    let unread_connect_count: i64 = sqlx::query_scalar(
        r#"
        SELECT COALESCE(SUM(cnt), 0)::bigint FROM (
            SELECT COUNT(*) AS cnt
            FROM messages m
            JOIN conversations c ON c.id = m.conversation_id
            WHERE (c.user_low_id = $1 AND NOT c.user_low_deleted AND m.sender_id IS DISTINCT FROM $1
                   AND (c.user_low_last_read_at IS NULL OR m.created_at > c.user_low_last_read_at))
               OR (c.user_high_id = $1 AND NOT c.user_high_deleted AND m.sender_id IS DISTINCT FROM $1
                   AND (c.user_high_last_read_at IS NULL OR m.created_at > c.user_high_last_read_at))
        ) sub
        "#,
    )
    .bind(auth.user_id)
    .fetch_one(&state.db)
    .await?;

    Ok(Json(AuthMeResponse {
        verified_profile: user.to_verified_profile(),
        user: user.to_profile_response(counts.0, counts.1, counts.2),
        unread_connect_count,
    }))
}

#[derive(Debug, Deserialize)]
struct RefreshRequest {
    refresh_token: String,
}

#[derive(Debug, Serialize)]
struct TokenPairResponse {
    access_token: String,
    refresh_token: String,
}

async fn refresh_tokens(
    State(state): State<AppState>,
    Json(req): Json<RefreshRequest>,
) -> AppResult<Json<TokenPairResponse>> {
    let raw = req.refresh_token.trim();
    if raw.is_empty() {
        return Err(AppError::Unauthorized("Missing refresh_token.".to_string()));
    }
    let token_hash = hash_refresh_token(raw);

    let mut tx = state.db.begin().await?;

    let row: Option<(Uuid, Uuid, Uuid, chrono::DateTime<Utc>, Option<chrono::DateTime<Utc>>)> =
        sqlx::query_as(
            r#"
            SELECT id, user_id, family_id, expires_at, revoked_at
            FROM refresh_tokens
            WHERE token_hash = $1
            FOR UPDATE
            "#,
        )
        .bind(&token_hash)
        .fetch_optional(&mut *tx)
        .await?;

    let Some((token_id, user_id, family_id, expires_at, revoked_at)) = row else {
        return Err(AppError::Unauthorized("Invalid refresh token.".to_string()));
    };

    if revoked_at.is_some() {
        // Token reuse detected — revoke entire family immediately.
        sqlx::query("UPDATE refresh_tokens SET revoked_at = NOW() WHERE family_id = $1 AND revoked_at IS NULL")
            .bind(family_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Err(AppError::Unauthorized(
            "Refresh token reuse detected. Please sign in again.".to_string(),
        ));
    }

    if Utc::now() > expires_at {
        sqlx::query("UPDATE refresh_tokens SET revoked_at = NOW() WHERE id = $1")
            .bind(token_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Err(AppError::Unauthorized("Refresh token has expired.".to_string()));
    }

    let account_status: Option<(bool, Option<String>, bool)> = sqlx::query_as(
        r#"
        SELECT
            (u.is_suspended AND (u.suspended_until IS NULL OR u.suspended_until > NOW())),
            u.suspension_reason,
            EXISTS(SELECT 1 FROM blocked_emails be WHERE LOWER(be.email) = LOWER(u.email))
        FROM users u
        WHERE u.id = $1
        "#,
    )
    .bind(user_id)
    .fetch_optional(&mut *tx)
    .await?;

    match account_status {
        None => {
            return Err(AppError::Unauthorized("Account no longer exists.".to_string()));
        }
        Some((_, _, true)) => {
            sqlx::query("UPDATE refresh_tokens SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL")
                .bind(user_id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Err(AppError::Forbidden(
                "This email address has been blocked from accessing Trashly.".to_string(),
            ));
        }
        Some((true, reason, false)) => {
            sqlx::query("UPDATE refresh_tokens SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL")
                .bind(user_id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            let msg = match reason.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(r) => format!("Your account has been suspended: {r}"),
                None => "Your account has been suspended.".to_string(),
            };
            return Err(AppError::Forbidden(msg));
        }
        Some((false, _, false)) => {}
    }

    sqlx::query("UPDATE refresh_tokens SET revoked_at = NOW() WHERE id = $1")
        .bind(token_id)
        .execute(&mut *tx)
        .await?;

    let new_raw_refresh = generate_refresh_token();
    let new_hash = hash_refresh_token(&new_raw_refresh);
    let new_expires = Utc::now() + Duration::days(state.config.refresh_token_ttl_days.max(1));

    sqlx::query(
        "INSERT INTO refresh_tokens (user_id, token_hash, family_id, expires_at) VALUES ($1, $2, $3, $4)",
    )
    .bind(user_id)
    .bind(&new_hash)
    .bind(family_id)
    .bind(new_expires)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    let access_token = mint_access_token(&state.config, user_id)?;

    Ok(Json(TokenPairResponse {
        access_token,
        refresh_token: new_raw_refresh,
    }))
}

#[derive(Debug, Deserialize)]
struct LogoutRequest {
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    push_token: Option<String>,
}

async fn logout(
    auth: AuthUser,
    State(state): State<AppState>,
    body: Option<Json<LogoutRequest>>,
) -> AppResult<StatusCode> {
    if let Some(Json(req)) = body {
        if let Some(rt) = req.refresh_token.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let hash = hash_refresh_token(rt);
            sqlx::query(
                "UPDATE refresh_tokens SET revoked_at = NOW() WHERE token_hash = $1 AND user_id = $2",
            )
            .bind(hash)
            .bind(auth.user_id)
            .execute(&state.db)
            .await?;
        }
        if let Some(pt) = req.push_token.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            sqlx::query("DELETE FROM user_devices WHERE user_id = $1 AND push_token = $2")
                .bind(auth.user_id)
                .bind(pt)
                .execute(&state.db)
                .await?;
        }
    } else {
        sqlx::query("UPDATE refresh_tokens SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL")
            .bind(auth.user_id)
            .execute(&state.db)
            .await?;
    }

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
struct HandleCheckQuery {
    handle: String,
}

#[derive(Debug, Serialize)]
struct HandleCheckResponse {
    handle: String,
    availability: &'static str,
}

async fn check_handle(
    State(state): State<AppState>,
    Query(q): Query<HandleCheckQuery>,
) -> AppResult<Json<HandleCheckResponse>> {
    let cleaned = normalize_handle_input(&q.handle);
    let availability = evaluate_handle_availability(&state, &cleaned, None).await?;
    Ok(Json(HandleCheckResponse {
        handle: cleaned,
        availability,
    }))
}

#[derive(Debug, Deserialize)]
struct HandleSuggestionsQuery {
    count: Option<usize>,
}

#[derive(Debug, Serialize)]
struct HandleSuggestionsResponse {
    handles: Vec<String>,
}

async fn suggest_handles(
    State(state): State<AppState>,
    Query(q): Query<HandleSuggestionsQuery>,
) -> AppResult<Json<HandleSuggestionsResponse>> {
    let count = q.count.unwrap_or(4).clamp(1, 10);
    let mut candidates = Vec::with_capacity(count * 3);
    {
        let mut rng = rand::thread_rng();
        for _ in 0..(count * 4) {
            let adj = HANDLE_ADJECTIVES.choose(&mut rng).unwrap_or(&"silent");
            let noun = HANDLE_NOUNS.choose(&mut rng).unwrap_or(&"spark");
            let num: u16 = rng.gen_range(10..999);
            let cand = if rng.gen_bool(0.5) {
                format!("{adj}_{noun}")
            } else {
                format!("{adj}_{noun}_{num}")
            };
            if is_valid_handle_syntax(&cand) {
                candidates.push(cand);
            }
        }
    }

    let lower_candidates: Vec<String> = candidates.iter().map(|s| s.to_lowercase()).collect();
    let taken_users: Vec<String> = sqlx::query_scalar(
        "SELECT COALESCE(LOWER(handle), '') FROM users WHERE handle IS NOT NULL AND LOWER(handle) = ANY($1)",
    )
    .bind(&lower_candidates)
    .fetch_all(&state.db)
    .await?;

    let mut blocked: HashSet<String> = taken_users.into_iter().collect();
    for r in RESERVED_HANDLES {
        blocked.insert((*r).to_string());
    }
    let mut result = Vec::with_capacity(count);
    for c in candidates {
        if !blocked.contains(&c.to_lowercase()) && !result.contains(&c) {
            result.push(c);
            if result.len() >= count {
                break;
            }
        }
    }

    Ok(Json(HandleSuggestionsResponse { handles: result }))
}

#[derive(Debug, Deserialize)]
struct OnboardingRequest {
    handle: String,
}

#[derive(Debug, Serialize)]
struct OnboardingResponse {
    user: UserProfileResponse,
}

async fn complete_onboarding(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<OnboardingRequest>,
) -> AppResult<Json<OnboardingResponse>> {
    let cleaned = normalize_handle_input(&req.handle);
    let availability = evaluate_handle_availability(&state, &cleaned, Some(auth.user_id)).await?;
    match availability {
        "available" => {}
        "taken" => {
            return Err(AppError::HandleTaken {
                message: "That handle is already taken. Choose another.".to_string(),
            })
        }
        "tooShort" => {
            return Err(AppError::validation_field(
                "handle",
                "Handle must be at least 3 characters.",
            ))
        }
        _ => {
            return Err(AppError::validation_field(
                "handle",
                "Use 3–20 letters, numbers, or underscores.",
            ))
        }
    }

    sqlx::query("UPDATE users SET handle = $1, updated_at = NOW() WHERE id = $2")
        .bind(&cleaned)
        .bind(auth.user_id)
        .execute(&state.db)
        .await?;

    let user = fetch_user_profile(&state.db, auth.user_id).await?;
    Ok(Json(OnboardingResponse { user }))
}

pub async fn evaluate_handle_availability(
    state: &AppState,
    cleaned: &str,
    exclude_user_id: Option<Uuid>,
) -> AppResult<&'static str> {
    if cleaned.len() < 3 {
        return Ok("tooShort");
    }
    if !is_valid_handle_syntax(cleaned) {
        return Ok("invalid");
    }
    let lower = cleaned.to_lowercase();
    if RESERVED_HANDLES.contains(&lower.as_str()) {
        return Ok("taken");
    }

    let exists: bool = if let Some(uid) = exclude_user_id {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM users WHERE handle IS NOT NULL AND LOWER(handle) = $1 AND id <> $2)",
        )
        .bind(&lower)
        .bind(uid)
        .fetch_one(&state.db)
        .await?
    } else {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM users WHERE handle IS NOT NULL AND LOWER(handle) = $1)",
        )
        .bind(&lower)
        .fetch_one(&state.db)
        .await?
    };

    if exists {
        Ok("taken")
    } else {
        Ok("available")
    }
}

fn generate_pkce_pair() -> (String, String) {
    use rand::RngCore;
    let mut bytes = [0u8; 48];
    rand::thread_rng().fill_bytes(&mut bytes);
    let verifier = URL_SAFE_NO_PAD.encode(bytes);
    let digest = Sha256::digest(verifier.as_bytes());
    let challenge = URL_SAFE_NO_PAD.encode(digest);
    (verifier, challenge)
}

fn extract_nitw_batch(local_part: &str) -> Option<String> {
    let re = Regex::new(r"^[a-z]{1,4}(\d{2})[a-z0-9]+$").ok()?;
    let lower = local_part.to_lowercase();
    let caps = re.captures(&lower)?;
    Some(format!("Batch '{}", &caps[1]))
}

fn parse_bool_claim(val: Option<&Value>) -> bool {
    match val {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.trim().eq_ignore_ascii_case("true"),
        _ => false,
    }
}

fn render_callback_html(
    title: &str,
    subtitle: &str,
    deep_link: Option<&str>,
    is_success: bool,
) -> String {
    let accent = if is_success { "#16a34a" } else { "#dc2626" };
    let safe_title = html_escape(title);
    let safe_subtitle = html_escape(subtitle);
    let (script, button) = if let Some(url) = deep_link {
        let safe_url = html_escape(url);
        let js_url = serde_json::to_string(url).unwrap_or_else(|_| "\"\"".to_string());
        (
            format!("<script>setTimeout(function(){{ window.location.href = {js_url}; }}, 700);</script>"),
            format!(r#"<a class="btn" href="{safe_url}">Return to Trashly App</a>"#),
        )
    } else {
        (String::new(), String::new())
    };

    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>{safe_title}</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; background: #0f1115; color: #f4f4f5; margin: 0; padding: 24px; display: flex; justify-content: center; align-items: center; min-height: 100vh; }}
  .card {{ width: 100%; max-width: 460px; background: #181b22; border: 1px solid #2a2f3a; border-radius: 16px; padding: 24px; }}
  .badge {{ display: inline-block; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; background: {accent}22; color: {accent}; border: 1px solid {accent}55; margin-bottom: 12px; }}
  h1 {{ margin: 0 0 8px; font-size: 20px; }}
  p {{ margin: 0 0 18px; color: #a1a1aa; line-height: 1.5; }}
  .btn {{ display: inline-block; padding: 12px 18px; border-radius: 10px; background: #ffffff; color: #09090b; text-decoration: none; font-weight: 600; }}
</style>
{script}
</head>
<body>
  <div class="card">
    <div class="badge">Trashly Campus Auth</div>
    <h1>{safe_title}</h1>
    <p>{safe_subtitle}</p>
    {button}
  </div>
</body>
</html>"#
    )
}

fn html_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

/// Student gender lookup against `public.boys` and `public.girls` (partitioned by `year_prefix`)
/// inside the primary application database.
pub async fn lookup_gender_by_roll_no(
    db: &PgPool,
    roll_no: &str,
) -> Option<&'static str> {
    let normalized = roll_no.trim().to_ascii_uppercase();
    if !normalized.is_ascii() || normalized.len() < 2 {
        return None;
    }
    let year_prefix = &normalized[..2];

    let result: Result<Option<String>, sqlx::Error> = sqlx::query_scalar(
        r#"
        SELECT 'Male'::text AS gender
        FROM public.boys
        WHERE year_prefix = $1 AND roll_no = $2
        UNION ALL
        SELECT 'Female'::text AS gender
        FROM public.girls
        WHERE year_prefix = $1 AND roll_no = $2
        LIMIT 1
        "#,
    )
    .bind(year_prefix)
    .bind(&normalized)
    .fetch_optional(db)
    .await;

    match result {
        Ok(Some(g)) if g == "Female" => Some("Female"),
        Ok(Some(g)) if g == "Male" => Some("Male"),
        Ok(_) => None,
        Err(e) => {
            tracing::warn!(error = %e, "Student gender lookup against public.boys/public.girls skipped");
            None
        }
    }
}
