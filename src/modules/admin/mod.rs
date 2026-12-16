pub mod auth;
pub mod campus;
pub mod moderation;
pub mod users;

use axum::Router;
use rand::RngCore;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{config::Config, modules::media::hmac_sha256, state::AppState};

const PBKDF2_ITERATIONS: u32 = 100_000;

pub fn router() -> Router<AppState> {
    Router::new()
        .merge(auth::router())
        .merge(campus::router())
        .merge(users::router())
        .merge(moderation::router())
}

/// Ensures an initial `super_admin` exists on startup when bootstrap env vars are configured.
pub async fn bootstrap_initial_admin(db: &PgPool, config: &Config) -> anyhow::Result<()> {
    let email = config.admin_bootstrap_email.trim().to_lowercase();
    let password = config.admin_bootstrap_password.trim();
    if email.is_empty() || password.is_empty() {
        return Ok(());
    }

    let name = if config.admin_bootstrap_name.trim().is_empty() {
        "Super Admin"
    } else {
        config.admin_bootstrap_name.trim()
    };

    let password_hash = hash_password(password);

    sqlx::query(
        r#"
        INSERT INTO admins (email, name, password_hash, role)
        VALUES ($1, $2, $3, 'super_admin')
        ON CONFLICT (email) DO NOTHING
        "#,
    )
    .bind(&email)
    .bind(name)
    .bind(&password_hash)
    .execute(db)
    .await?;

    tracing::info!(email = %email, "Ensured bootstrap super_admin account");
    Ok(())
}

/// Records a non-PII admin audit log entry (best-effort; never logs real_name, email, roll_no, or chat content).
pub async fn record_audit_log(
    db: &PgPool,
    admin_id: Uuid,
    action: &str,
    target_type: &str,
    target_id: &str,
    metadata: Value,
) {
    if let Err(e) = sqlx::query(
        r#"
        INSERT INTO admin_audit_logs (admin_id, action, target_type, target_id, metadata)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(admin_id)
    .bind(action)
    .bind(target_type)
    .bind(target_id)
    .bind(metadata)
    .execute(db)
    .await
    {
        tracing::warn!(error = %e, action = %action, "Failed to insert admin audit log");
    }
}

/// Hashes an admin password using PBKDF2-HMAC-SHA256 with a 16-byte random salt.
pub fn hash_password(password: &str) -> String {
    let mut salt = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut salt);
    let derived = pbkdf2_hmac_sha256(password.as_bytes(), &salt, PBKDF2_ITERATIONS);
    format!(
        "pbkdf2_sha256${PBKDF2_ITERATIONS}${}${}",
        hex::encode(salt),
        hex::encode(derived)
    )
}

/// Verifies a password against a stored `pbkdf2_sha256$iters$salt_hex$hash_hex` string.
pub fn verify_password(password: &str, stored: &str) -> bool {
    let mut parts = stored.split('$');
    let (Some(scheme), Some(iters_str), Some(salt_hex), Some(hash_hex), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    if scheme != "pbkdf2_sha256" {
        return false;
    }
    let Ok(iters) = iters_str.parse::<u32>() else {
        return false;
    };
    if iters == 0 {
        return false;
    }
    let (Ok(salt), Ok(expected)) = (hex::decode(salt_hex), hex::decode(hash_hex)) else {
        return false;
    };
    if expected.len() != 32 {
        return false;
    }
    let computed = pbkdf2_hmac_sha256(password.as_bytes(), &salt, iters);
    let mut diff = 0u8;
    for (a, b) in computed.iter().zip(expected.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut msg = Vec::with_capacity(salt.len() + 4);
    msg.extend_from_slice(salt);
    msg.extend_from_slice(&1u32.to_be_bytes());

    let mut u = hmac_sha256(password, &msg);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha256(password, &u);
        for (dst, src) in out.iter_mut().zip(u.iter()) {
            *dst ^= *src;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_hash_and_verify_roundtrip() {
        let hash = hash_password("correct-horse-battery-staple");
        assert!(hash.starts_with("pbkdf2_sha256$100000$"));
        assert!(verify_password("correct-horse-battery-staple", &hash));
        assert!(!verify_password("wrong-password", &hash));
        assert!(!verify_password("correct-horse-battery-staple", "invalid"));
    }
}
