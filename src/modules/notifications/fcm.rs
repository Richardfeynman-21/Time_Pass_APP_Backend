use std::{fs, sync::Arc};

use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, Duration, Utc};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::RwLock;

use crate::config::Config;

const FCM_SCOPE: &str = "https://www.googleapis.com/auth/firebase.messaging";
const GOOGLE_OAUTH_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";

#[derive(Debug, Clone, Deserialize)]
struct ServiceAccountCreds {
    client_email: String,
    private_key: String,
    #[serde(default)]
    project_id: Option<String>,
}

#[derive(Debug, Clone)]
struct CachedToken {
    access_token: String,
    expires_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct FcmJwtClaims<'a> {
    iss: &'a str,
    scope: &'a str,
    aud: &'a str,
    iat: i64,
    exp: i64,
}

#[derive(Debug, Deserialize)]
struct GoogleOAuthTokenResponse {
    access_token: String,
    expires_in: i64,
}

#[derive(Debug)]
pub enum FcmSendOutcome {
    Sent,
    UnregisteredToken,
    RetryableError(String),
    PermanentError(String),
}

pub struct FcmClient {
    http: reqwest::Client,
    project_id: String,
    creds: Option<ServiceAccountCreds>,
    cached_token: Arc<RwLock<Option<CachedToken>>>,
}

impl FcmClient {
    pub fn new(http: reqwest::Client, config: &Config) -> Self {
        let creds = load_service_account_creds(config);
        let project_id = if !config.fcm_project_id.trim().is_empty() {
            config.fcm_project_id.trim().to_string()
        } else {
            creds
                .as_ref()
                .and_then(|c| c.project_id.clone())
                .unwrap_or_default()
        };

        Self {
            http,
            project_id,
            creds,
            cached_token: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn send_to_token(
        &self,
        device_token: &str,
        title: &str,
        body: &str,
        channel_id: &str,
        route: &str,
        entity_id: Option<&str>,
        chat_id: Option<&str>,
    ) -> FcmSendOutcome {
        if self.project_id.is_empty() || self.creds.is_none() {
            tracing::info!(
                device_token = %device_token,
                channel_id = %channel_id,
                route = %route,
                title = %title,
                body = %body,
                "FCM_PROJECT_ID or service account unset; logged push notification locally"
            );
            return FcmSendOutcome::Sent;
        }

        let access_token = match self.get_access_token().await {
            Ok(tok) => tok,
            Err(e) => return FcmSendOutcome::RetryableError(format!("FCM token error: {e}")),
        };

        let url = format!(
            "https://fcm.googleapis.com/v1/projects/{}/messages:send",
            self.project_id
        );

        let mut data_map = serde_json::Map::new();
        data_map.insert("route".to_string(), Value::String(route.to_string()));
        data_map.insert(
            "channel_id".to_string(),
            Value::String(channel_id.to_string()),
        );
        data_map.insert("title".to_string(), Value::String(title.to_string()));
        data_map.insert("body".to_string(), Value::String(body.to_string()));
        if let Some(eid) = entity_id {
            data_map.insert("entity_id".to_string(), Value::String(eid.to_string()));
        }
        if let Some(cid) = chat_id {
            data_map.insert("chat_id".to_string(), Value::String(cid.to_string()));
        }

        let payload = json!({
            "message": {
                "token": device_token,
                "notification": {
                    "title": title,
                    "body": body,
                },
                "android": {
                    "priority": "high",
                    "notification": {
                        "channel_id": channel_id,
                    }
                },
                "apns": {
                    "payload": {
                        "aps": {
                            "sound": "default"
                        }
                    }
                },
                "data": Value::Object(data_map),
            }
        });

        let resp = match self
            .http
            .post(&url)
            .bearer_auth(&access_token)
            .json(&payload)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return FcmSendOutcome::RetryableError(format!("FCM network error: {e}")),
        };

        let status = resp.status();
        if status.is_success() {
            return FcmSendOutcome::Sent;
        }

        let resp_text = resp.text().await.unwrap_or_default();
        if resp_text.contains("UNREGISTERED") || resp_text.contains("INVALID_ARGUMENT") {
            return FcmSendOutcome::UnregisteredToken;
        }

        if status.as_u16() == 429 || status.is_server_error() {
            return FcmSendOutcome::RetryableError(format!("FCM HTTP {status}: {resp_text}"));
        }

        FcmSendOutcome::PermanentError(format!("FCM HTTP {status}: {resp_text}"))
    }

    async fn get_access_token(&self) -> Result<String, String> {
        {
            let guard = self.cached_token.read().await;
            if let Some(cached) = guard.as_ref() {
                if Utc::now() + Duration::minutes(5) < cached.expires_at {
                    return Ok(cached.access_token.clone());
                }
            }
        }

        let creds = self
            .creds
            .as_ref()
            .ok_or_else(|| "Missing FCM credentials".to_string())?;

        let now = Utc::now().timestamp();
        let claims = FcmJwtClaims {
            iss: &creds.client_email,
            scope: FCM_SCOPE,
            aud: GOOGLE_OAUTH_TOKEN_URL,
            iat: now,
            exp: now + 3600,
        };

        let encoding_key = EncodingKey::from_rsa_pem(creds.private_key.as_bytes())
            .map_err(|e| format!("Invalid FCM RSA private key: {e}"))?;

        let assertion = encode(&Header::new(Algorithm::RS256), &claims, &encoding_key)
            .map_err(|e| format!("Failed to sign FCM JWT assertion: {e}"))?;

        let resp = self
            .http
            .post(GOOGLE_OAUTH_TOKEN_URL)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ])
            .send()
            .await
            .map_err(|e| format!("OAuth token request failed: {e}"))?;

        if !resp.status().is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("OAuth token exchange failed: {text}"));
        }

        let parsed: GoogleOAuthTokenResponse = resp
            .json()
            .await
            .map_err(|e| format!("Invalid OAuth token JSON: {e}"))?;

        let cached = CachedToken {
            access_token: parsed.access_token.clone(),
            expires_at: Utc::now() + Duration::seconds(parsed.expires_in.max(60)),
        };

        let mut guard = self.cached_token.write().await;
        *guard = Some(cached);
        Ok(parsed.access_token)
    }
}

fn load_service_account_creds(config: &Config) -> Option<ServiceAccountCreds> {
    if !config.fcm_service_account_json.trim().is_empty() {
        let raw = config.fcm_service_account_json.trim();
        let json_str = if raw.starts_with('{') {
            raw.to_string()
        } else {
            let decoded = STANDARD.decode(raw).ok()?;
            String::from_utf8(decoded).ok()?
        };
        match serde_json::from_str::<ServiceAccountCreds>(&json_str) {
            Ok(creds) => return Some(creds),
            Err(e) => {
                tracing::error!(error = %e, "Failed to parse FCM_SERVICE_ACCOUNT_JSON");
            }
        }
    }

    if !config.fcm_service_account_path.trim().is_empty() {
        match fs::read_to_string(config.fcm_service_account_path.trim()) {
            Ok(contents) => match serde_json::from_str::<ServiceAccountCreds>(&contents) {
                Ok(creds) => return Some(creds),
                Err(e) => {
                    tracing::error!(error = %e, "Failed to parse FCM service account file");
                }
            },
            Err(e) => {
                tracing::error!(error = %e, "Failed to read FCM_SERVICE_ACCOUNT_PATH");
            }
        }
    }

    None
}
