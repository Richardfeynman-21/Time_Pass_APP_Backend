use std::sync::Arc;

use aws_sdk_s3::Client as S3Client;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

use crate::{
    cache::{HotCache, PriorityEventsStore, ReportRateLimiter},
    config::Config,
    modules::notifications::{email::EmailSender, fcm::FcmClient},
    realtime::hub::WsHub,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthPortalMode {
    Student,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OAuthSessionStatus {
    Pending,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifiedCampusProfilePayload {
    pub gender_label: String,
    pub domain_label: String,
    pub cohort_badge: String,
    pub mode: AuthPortalMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    pub is_nitw_student: bool,
}

#[derive(Debug, Clone)]
pub struct OAuthSessionRecord {
    pub session_id: String,
    pub code_verifier: String,
    pub status: OAuthSessionStatus,
    pub user_id: Option<Uuid>,
    pub access_token: Option<String>,
    pub refresh_token: Option<String>,
    pub verified_profile: Option<VerifiedCampusProfilePayload>,
    pub error_message: Option<String>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub config: Arc<Config>,
    pub s3: S3Client,
    pub http: reqwest::Client,
    pub ws_hub: Arc<WsHub>,
    pub oauth_sessions: Arc<DashMap<String, OAuthSessionRecord>>,
    pub ffmpeg_sem: Arc<Semaphore>,
    pub notif_notify: Arc<Notify>,
    pub fcm_client: Arc<FcmClient>,
    pub email_sender: Arc<dyn EmailSender>,
    pub hot_cache: Arc<HotCache>,
    pub priority_events: Arc<PriorityEventsStore>,
    pub report_rate_limiter: Arc<ReportRateLimiter>,
}
