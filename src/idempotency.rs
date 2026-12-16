use axum::{
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::error::{AppError, AppResult};

const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

/// Resolves an idempotency key from the `Idempotency-Key` HTTP header or `client_nonce` body field.
/// Returns `Ok(None)` when neither is provided (or both are blank).
/// Rejects conflicting non-empty values or keys longer than 128 characters.
pub fn resolve_idempotency_key(
    headers: &HeaderMap,
    client_nonce: Option<&str>,
) -> AppResult<Option<String>> {
    let header_key = match headers.get("idempotency-key") {
        Some(val) => {
            let s = val
                .to_str()
                .map_err(|_| {
                    AppError::validation_field(
                        "idempotency_key",
                        "Idempotency-Key header must be valid UTF-8.",
                    )
                })?
                .trim();
            if s.is_empty() {
                None
            } else {
                Some(s.to_string())
            }
        }
        None => None,
    };

    let body_key = client_nonce
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let resolved = match (header_key, body_key) {
        (Some(h), Some(b)) if h != b => {
            return Err(AppError::validation_field(
                "client_nonce",
                "Idempotency-Key header and client_nonce must match when both are provided.",
            ));
        }
        (Some(h), _) => Some(h),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    if let Some(ref k) = resolved {
        if k.len() > MAX_IDEMPOTENCY_KEY_LEN {
            return Err(AppError::validation_field(
                "idempotency_key",
                "Idempotency key must be at most 128 characters.",
            ));
        }
    }

    Ok(resolved)
}

/// Computes a deterministic SHA-256 hex digest of a serializable request payload.
pub fn hash_request_payload<T: Serialize>(payload: &T) -> AppResult<String> {
    let bytes = serde_json::to_vec(payload)
        .map_err(|e| AppError::Internal(format!("Failed to hash request payload: {e}")))?;
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    Ok(hex::encode(hasher.finalize()))
}

/// Acquires a transaction-scoped advisory lock on `(user_id, scope, key)` and returns any cached
/// response if the key was already completed within its TTL.
pub async fn check_idempotency<R: DeserializeOwned>(
    tx: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
    scope: &str,
    key: &str,
    request_hash: &str,
) -> AppResult<Option<(StatusCode, Json<R>)>> {
    let lock_input = format!("{user_id}:{scope}:{key}");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(&lock_input)
        .execute(&mut **tx)
        .await?;

    let existing: Option<(String, i16, Value)> = sqlx::query_as(
        r#"
        SELECT request_hash, status_code, response_body
        FROM idempotency_keys
        WHERE user_id = $1
          AND scope = $2
          AND idempotency_key = $3
          AND expires_at > NOW()
        "#,
    )
    .bind(user_id)
    .bind(scope)
    .bind(key)
    .fetch_optional(&mut **tx)
    .await?;

    let Some((stored_hash, status_code, response_body)) = existing else {
        return Ok(None);
    };

    if stored_hash != request_hash {
        return Err(AppError::validation_field(
            "idempotency_key",
            "Idempotency key was already used with a different request payload.",
        ));
    }

    let status = StatusCode::from_u16(status_code as u16).unwrap_or(StatusCode::OK);
    let parsed: R = serde_json::from_value(response_body)
        .map_err(|e| AppError::Internal(format!("Failed to decode cached response: {e}")))?;
    Ok(Some((status, Json(parsed))))
}

/// Persists an idempotent response inside the active transaction so replays return it verbatim.
pub async fn store_idempotency<R: Serialize>(
    tx: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
    scope: &str,
    key: &str,
    request_hash: &str,
    status: StatusCode,
    response: &R,
) -> AppResult<()> {
    let body = serde_json::to_value(response)
        .map_err(|e| AppError::Internal(format!("Failed to serialize idempotent response: {e}")))?;

    sqlx::query(
        r#"
        INSERT INTO idempotency_keys (
            user_id, scope, idempotency_key, request_hash, status_code, response_body, expires_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, NOW() + INTERVAL '24 hours')
        ON CONFLICT (user_id, scope, idempotency_key) DO UPDATE SET
            request_hash = EXCLUDED.request_hash,
            status_code = EXCLUDED.status_code,
            response_body = EXCLUDED.response_body,
            expires_at = EXCLUDED.expires_at,
            created_at = NOW()
        "#,
    )
    .bind(user_id)
    .bind(scope)
    .bind(key)
    .bind(request_hash)
    .bind(status.as_u16() as i16)
    .bind(body)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn resolves_header_or_client_nonce() {
        let mut headers = HeaderMap::new();
        assert_eq!(resolve_idempotency_key(&headers, None).unwrap(), None);
        assert_eq!(resolve_idempotency_key(&headers, Some("  ")).unwrap(), None);
        assert_eq!(
            resolve_idempotency_key(&headers, Some(" nonce-1 ")).unwrap(),
            Some("nonce-1".to_string())
        );

        headers.insert("Idempotency-Key", HeaderValue::from_static("hdr-1"));
        assert_eq!(
            resolve_idempotency_key(&headers, None).unwrap(),
            Some("hdr-1".to_string())
        );
        assert_eq!(
            resolve_idempotency_key(&headers, Some("hdr-1")).unwrap(),
            Some("hdr-1".to_string())
        );
        assert!(resolve_idempotency_key(&headers, Some("different")).is_err());
    }

    #[test]
    fn rejects_overlong_idempotency_key() {
        let headers = HeaderMap::new();
        let long = "a".repeat(129);
        assert!(resolve_idempotency_key(&headers, Some(&long)).is_err());
    }

    #[test]
    fn hashes_request_payload_deterministically() {
        let h1 = hash_request_payload(&("hello", Some("m1"), None::<&str>)).unwrap();
        let h2 = hash_request_payload(&("hello", Some("m1"), None::<&str>)).unwrap();
        let h3 = hash_request_payload(&("hello", Some("m2"), None::<&str>)).unwrap();
        assert_eq!(h1, h2);
        assert_ne!(h1, h3);
    }
}
