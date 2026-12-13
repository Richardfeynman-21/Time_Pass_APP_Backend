use std::time::Duration;

use chrono::Utc;

use crate::state::AppState;

pub fn spawn_cleanup_worker(state: AppState) {
    // 60-second tick: expired autoPurge posts + expired in-memory OAuth sessions
    let st_fast = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            purge_expired_posts(&st_fast).await;
            purge_expired_oauth_sessions(&st_fast);
        }
    });

    // 5-minute tick: hot_score recomputation + expired expiring conversations
    let st_medium = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(300));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            recompute_hot_scores(&st_medium).await;
            purge_expired_conversations(&st_medium).await;
        }
    });

    // 15-minute tick: orphan R2 media (>2h unattached) + expired refresh tokens
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(900));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            purge_orphan_media(&state).await;
            purge_expired_refresh_tokens(&state).await;
        }
    });
}

async fn purge_expired_posts(state: &AppState) {
    match sqlx::query(
        "DELETE FROM posts WHERE expires_at IS NOT NULL AND expires_at <= NOW()",
    )
    .execute(&state.db)
    .await
    {
        Ok(res) if res.rows_affected() > 0 => {
            state.hot_cache.invalidate_feeds();
            state.hot_cache.invalidate_discovery();
            tracing::info!(deleted = res.rows_affected(), "Purged expired autoPurge posts");
        }
        Err(e) => tracing::warn!(error = %e, "Failed to purge expired posts"),
        _ => {}
    }
}

fn purge_expired_oauth_sessions(state: &AppState) {
    let now = Utc::now();
    state
        .oauth_sessions
        .retain(|_, record| record.expires_at > now);
}

async fn recompute_hot_scores(state: &AppState) {
    match sqlx::query(
        r#"
        UPDATE posts
        SET hot_score = (
            CASE WHEN score > 0 THEN 1.0 WHEN score < 0 THEN -1.0 ELSE 0.0 END
            * LOG(GREATEST(ABS(score), 1))
            + (EXTRACT(EPOCH FROM created_at) - 1700000000.0) / 45000.0
        )
        WHERE NOT is_hidden
          AND created_at > NOW() - INTERVAL '7 days'
        "#,
    )
    .execute(&state.db)
    .await
    {
        Ok(res) if res.rows_affected() > 0 => {
            state.hot_cache.invalidate_feeds();
        }
        Err(e) => tracing::warn!(error = %e, "Failed to recompute hot scores"),
        _ => {}
    }
}

async fn purge_expired_conversations(state: &AppState) {
    if let Err(e) = sqlx::query(
        "DELETE FROM conversations WHERE is_expiring = TRUE AND expires_at IS NOT NULL AND expires_at <= NOW()",
    )
    .execute(&state.db)
    .await
    {
        tracing::warn!(error = %e, "Failed to purge expired conversations");
    }
}

async fn purge_orphan_media(state: &AppState) {
    let rows: Vec<(String, String)> = match sqlx::query_as(
        r#"
        SELECT id, r2_key
        FROM media_assets
        WHERE attached_at IS NULL
          AND created_at < NOW() - INTERVAL '2 hours'
        LIMIT 50
        "#,
    )
    .fetch_all(&state.db)
    .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(error = %e, "Failed to query orphan media");
            return;
        }
    };

    for (media_id, r2_key) in rows {
        if state.config.is_s3_configured() {
            if let Err(e) = state
                .s3
                .delete_object()
                .bucket(&state.config.s3_bucket)
                .key(&r2_key)
                .send()
                .await
            {
                tracing::warn!(media_id = %media_id, error = %e, "Failed to delete orphan R2 object");
                continue;
            }
        } else {
            crate::modules::media::delete_local_media_file(&state.config.local_media_dir, &r2_key)
                .await;
        }

        let _ = sqlx::query("DELETE FROM media_assets WHERE id = $1")
            .bind(&media_id)
            .execute(&state.db)
            .await;
    }
}

async fn purge_expired_refresh_tokens(state: &AppState) {
    if let Err(e) = sqlx::query(
        r#"
        DELETE FROM refresh_tokens
        WHERE expires_at < NOW()
           OR (revoked_at IS NOT NULL AND revoked_at < NOW() - INTERVAL '7 days')
        "#,
    )
    .execute(&state.db)
    .await
    {
        tracing::warn!(error = %e, "Failed to purge expired refresh tokens");
    }
}
