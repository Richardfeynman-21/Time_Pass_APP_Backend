use std::env;

#[derive(Clone, Debug)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub database_url: String,
    pub cors_allowed_origins: String,

    pub jwt_secret: String,
    pub jwt_access_ttl_seconds: i64,
    pub refresh_token_ttl_days: i64,

    pub google_client_id: String,
    pub google_client_secret: String,
    pub google_redirect_uri: String,
    pub google_hd_hint: String,
    pub allowed_student_domain: String,
    pub app_callback_scheme: String,
    pub oauth_session_ttl_seconds: i64,

    pub s3_endpoint_url: String,
    pub s3_region: String,
    pub s3_bucket: String,
    pub s3_access_key_id: String,
    pub s3_secret_access_key: String,
    pub media_public_base_url: String,
    pub local_media_dir: String,
    pub campus_maps_dir: String,
    pub public_base_url: String,

    pub fcm_project_id: String,
    pub fcm_service_account_path: String,
    pub fcm_service_account_json: String,

    pub resend_api_key: String,
    pub email_from: String,
    pub admin_alert_emails: Vec<String>,
    pub admin_webhook_url: String,

    pub admin_jwt_access_ttl_seconds: i64,
    pub admin_bootstrap_email: String,
    pub admin_bootstrap_password: String,
    pub admin_bootstrap_name: String,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let host = env_or("HOST", "0.0.0.0");
        let port = env_or("PORT", "8000")
            .parse::<u16>()
            .map_err(|e| anyhow::anyhow!("Invalid PORT: {e}"))?;

        let database_url = env::var("DATABASE_URL")
            .map_err(|_| anyhow::anyhow!("DATABASE_URL must be set"))?;
        let jwt_secret = env::var("JWT_SECRET")
            .map_err(|_| anyhow::anyhow!("JWT_SECRET must be set"))?;

        let admin_alert_emails = env_or("ADMIN_ALERT_EMAILS", "")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        Ok(Self {
            host,
            port,
            database_url,
            cors_allowed_origins: env_or("CORS_ALLOWED_ORIGINS", "*"),
            jwt_secret,
            jwt_access_ttl_seconds: env_or("JWT_ACCESS_TTL_SECONDS", "900")
                .parse()
                .unwrap_or(900),
            refresh_token_ttl_days: env_or("REFRESH_TOKEN_TTL_DAYS", "30")
                .parse()
                .unwrap_or(30),
            google_client_id: env_or("GOOGLE_CLIENT_ID", ""),
            google_client_secret: env_or("GOOGLE_CLIENT_SECRET", ""),
            google_redirect_uri: env_or(
                "GOOGLE_REDIRECT_URI",
                "http://localhost:8000/api/v1/auth/google/callback",
            ),
            google_hd_hint: env_or("GOOGLE_HD_HINT", "student.nitw.ac.in"),
            allowed_student_domain: env_or("ALLOWED_STUDENT_DOMAIN", "student.nitw.ac.in"),
            app_callback_scheme: env_or("APP_CALLBACK_SCHEME", "trashly://auth/callback"),
            oauth_session_ttl_seconds: env_or("OAUTH_SESSION_TTL_SECONDS", "600")
                .parse()
                .unwrap_or(600),
            s3_endpoint_url: env_or("S3_ENDPOINT_URL", ""),
            s3_region: env_or("S3_REGION", "auto"),
            s3_bucket: env_or("S3_BUCKET", "trashly-media"),
            s3_access_key_id: env_or("S3_ACCESS_KEY_ID", ""),
            s3_secret_access_key: env_or("S3_SECRET_ACCESS_KEY", ""),
            media_public_base_url: env_or("MEDIA_PUBLIC_BASE_URL", "")
                .trim_end_matches('/')
                .to_string(),
            local_media_dir: env_or("LOCAL_MEDIA_DIR", "./storage/media"),
            campus_maps_dir: env_or("CAMPUS_MAPS_DIR", "./maps"),
            public_base_url: env_or("PUBLIC_BASE_URL", "")
                .trim_end_matches('/')
                .to_string(),
            fcm_project_id: env_or("FCM_PROJECT_ID", ""),
            fcm_service_account_path: env_or("FCM_SERVICE_ACCOUNT_PATH", ""),
            fcm_service_account_json: env_or("FCM_SERVICE_ACCOUNT_JSON", ""),
            resend_api_key: env_or("RESEND_API_KEY", ""),
            email_from: env_or("EMAIL_FROM", "Trashly Alerts <alerts@trashly.app>"),
            admin_alert_emails,
            admin_webhook_url: env_or("ADMIN_WEBHOOK_URL", ""),
            admin_jwt_access_ttl_seconds: env_or("ADMIN_JWT_ACCESS_TTL_SECONDS", "3600")
                .parse()
                .unwrap_or(3600),
            admin_bootstrap_email: env_or("ADMIN_BOOTSTRAP_EMAIL", ""),
            admin_bootstrap_password: env_or("ADMIN_BOOTSTRAP_PASSWORD", ""),
            admin_bootstrap_name: env_or("ADMIN_BOOTSTRAP_NAME", "Super Admin"),
        })
    }

    pub fn is_google_configured(&self) -> bool {
        !self.google_client_id.trim().is_empty() && !self.google_client_secret.trim().is_empty()
    }

    pub fn is_s3_configured(&self) -> bool {
        !self.s3_bucket.trim().is_empty()
            && !self.s3_access_key_id.trim().is_empty()
            && !self.s3_secret_access_key.trim().is_empty()
    }
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}
