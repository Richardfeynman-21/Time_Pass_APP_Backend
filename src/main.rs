mod cache;
mod config;
mod error;
mod idempotency;
mod middleware;
mod modules;
mod pagination;
mod realtime;
mod state;
mod utils;
mod workers;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use aws_sdk_s3::config::{Builder as S3ConfigBuilder, Credentials, Region};
use axum::{
    extract::{DefaultBodyLimit, State},
    http::{HeaderValue, Method, StatusCode},
    routing::get,
    Json, Router,
};
use dashmap::DashMap;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::{Notify, Semaphore};
use tower_http::{
    compression::{
        predicate::{DefaultPredicate, NotForContentType, Predicate},
        CompressionLayer,
    },
    cors::{Any, CorsLayer},
    trace::{DefaultMakeSpan, DefaultOnFailure, DefaultOnRequest, DefaultOnResponse, TraceLayer},
};
use tracing::Level;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::{
    cache::{HotCache, PriorityEventsStore, ReportRateLimiter},
    config::Config,
    modules::notifications::{
        email::ResendEmailSender, fcm::FcmClient, worker::spawn_notification_worker,
    },
    realtime::{hub::WsHub, ws_handler::ws_upgrade_handler},
    state::AppState,
    workers::cleanup::spawn_cleanup_worker,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dotenv_err = dotenvy::dotenv().err();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "trashly_backend=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    if let Some(err) = dotenv_err {
        if !err.not_found() {
            tracing::warn!(error = %err, "Failed to parse .env file completely");
        }
    }

    let config = Arc::new(Config::from_env()?);

    let db = PgPoolOptions::new()
        .max_connections(25)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;

    sqlx::migrate!("./migrations").run(&db).await?;
    tracing::info!("PostgreSQL migrations applied successfully");

    modules::admin::bootstrap_initial_admin(&db, &config).await?;

    let s3 = build_s3_client(&config).await;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;

    let fcm_client = Arc::new(FcmClient::new(http.clone(), &config));
    let email_sender = Arc::new(ResendEmailSender::new(
        http.clone(),
        config.resend_api_key.clone(),
        config.email_from.clone(),
    ));

    let state = AppState {
        db,
        config: config.clone(),
        s3,
        http,
        ws_hub: Arc::new(WsHub::new()),
        oauth_sessions: Arc::new(DashMap::new()),
        ffmpeg_sem: Arc::new(Semaphore::new(2)),
        notif_notify: Arc::new(Notify::new()),
        fcm_client,
        email_sender,
        hot_cache: Arc::new(HotCache::new()),
        priority_events: Arc::new(PriorityEventsStore::new()),
        report_rate_limiter: Arc::new(ReportRateLimiter::new()),
    };

    spawn_notification_worker(state.clone());
    spawn_cleanup_worker(state.clone());

    let cors = build_cors_layer(&config.cors_allowed_origins);

    let api_v1 = Router::new()
        .merge(modules::auth::router())
        .merge(modules::media::router())
        .merge(modules::feed::router())
        .merge(modules::threads::router())
        .merge(modules::confessions::router())
        .merge(modules::campus::router())
        .merge(modules::connect::router())
        .merge(modules::chats::router())
        .merge(modules::profile::router())
        .merge(modules::notifications::routes::router())
        .merge(modules::admin::router());

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/ws/realtime", get(ws_upgrade_handler))
        .route(
            "/auth/google/callback",
            get(modules::auth::google_oauth_callback),
        )
        .nest("/api/v1", api_v1)
        .layer(DefaultBodyLimit::max(12 * 1024 * 1024))
        .layer(
            CompressionLayer::new().compress_when(
                DefaultPredicate::new().and(NotForContentType::const_new("application/zip")),
            ),
        )
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(DefaultMakeSpan::new().level(Level::INFO))
                .on_request(DefaultOnRequest::new().level(Level::INFO))
                .on_response(DefaultOnResponse::new().level(Level::INFO))
                .on_failure(DefaultOnFailure::new().level(Level::ERROR)),
        )
        .layer(cors)
        .with_state(state);

    let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
    tracing::info!(%addr, "Starting Trashly Rust backend");

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

async fn healthz(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let db_ok = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&state.db)
        .await
        .is_ok();

    if db_ok {
        (
            StatusCode::OK,
            Json(json!({
                "status": "ok",
                "db": "ok",
                "online_users": state.ws_hub.active_users_count(),
            })),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": "degraded",
                "db": "error",
            })),
        )
    }
}

async fn build_s3_client(config: &Config) -> aws_sdk_s3::Client {
    let creds = Credentials::new(
        &config.s3_access_key_id,
        &config.s3_secret_access_key,
        None,
        None,
        "trashly-env",
    );

    let region = Region::new(if config.s3_region.is_empty() {
        "auto".to_string()
    } else {
        config.s3_region.clone()
    });

    let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(region.clone())
        .credentials_provider(creds.clone())
        .load()
        .await;

    let mut s3_builder = S3ConfigBuilder::from(&sdk_config)
        .region(region)
        .credentials_provider(creds)
        .force_path_style(true);

    if !config.s3_endpoint_url.trim().is_empty() {
        s3_builder = s3_builder.endpoint_url(config.s3_endpoint_url.trim());
    }

    aws_sdk_s3::Client::from_conf(s3_builder.build())
}

fn build_cors_layer(origins: &str) -> CorsLayer {
    let trimmed = origins.trim();
    if trimmed == "*" || trimmed.is_empty() {
        CorsLayer::new()
            .allow_origin(Any)
            .allow_methods([
                Method::GET,
                Method::POST,
                Method::PUT,
                Method::PATCH,
                Method::DELETE,
                Method::OPTIONS,
            ])
            .allow_headers(Any)
    } else {
        let allowed: Vec<HeaderValue> = trimmed
            .split(',')
            .filter_map(|s| HeaderValue::from_str(s.trim()).ok())
            .collect();
        CorsLayer::new()
            .allow_origin(allowed)
            .allow_methods([
                Method::GET,
                Method::POST,
                Method::PUT,
                Method::PATCH,
                Method::DELETE,
                Method::OPTIONS,
            ])
            .allow_headers(Any)
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("Shutdown signal received; draining server");
}
