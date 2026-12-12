use std::{
    path::PathBuf,
    time::Duration,
};

use aws_sdk_s3::{
    presigning::PresigningConfig,
    primitives::ByteStream,
};
use axum::{
    extract::{Multipart, Path, State},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use tokio::{fs, process::Command};
use uuid::Uuid;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    state::AppState,
    utils::format_duration_label,
};

const MAX_IMAGE_BYTES: i64 = 2 * 1024 * 1024;
const MAX_VIDEO_BYTES: i64 = 10 * 1024 * 1024;
const MAX_WHISPER_AUDIO_BYTES: usize = 1_572_864; // 1.5 MB
const QUOTA_IMAGES_24H: i64 = 20;
const QUOTA_VIDEOS_24H: i64 = 3;
const QUOTA_AUDIO_24H: i64 = 10;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/media/presign", post(presign_media_upload))
        .route("/media/whisper-audio", post(upload_whisper_audio))
        .route("/media/audio/{media_id}", get(get_audio_stream_url))
}

#[derive(Debug, Deserialize)]
struct PresignRequest {
    purpose: String,
    content_type: String,
    size_bytes: i64,
}

#[derive(Debug, Serialize)]
struct PresignResponse {
    media_id: String,
    upload_url: String,
    public_url: String,
}

async fn presign_media_upload(
    auth: AuthUser,
    State(state): State<AppState>,
    Json(req): Json<PresignRequest>,
) -> AppResult<Json<PresignResponse>> {
    if req.size_bytes <= 0 {
        return Err(AppError::validation_field(
            "size_bytes",
            "File size must be greater than zero.",
        ));
    }

    let (is_video, ext) = match req.purpose.as_str() {
        "post_image" | "chat_image" => {
            let ext = match req.content_type.as_str() {
                "image/jpeg" => "jpg",
                "image/webp" => "webp",
                "image/png" => "png",
                _ => {
                    return Err(AppError::validation_field(
                        "content_type",
                        "Unsupported image MIME type. Use image/jpeg, image/webp, or image/png.",
                    ))
                }
            };
            if req.size_bytes > MAX_IMAGE_BYTES {
                return Err(AppError::validation_field(
                    "size_bytes",
                    "Image exceeds the 2 MB maximum upload limit.",
                ));
            }
            (false, ext)
        }
        "post_video" | "chat_video" => {
            if req.content_type != "video/mp4" {
                return Err(AppError::validation_field(
                    "content_type",
                    "Unsupported video MIME type. Use video/mp4.",
                ));
            }
            if req.size_bytes > MAX_VIDEO_BYTES {
                return Err(AppError::validation_field(
                    "size_bytes",
                    "Video exceeds the 10 MB maximum upload limit.",
                ));
            }
            (true, "mp4")
        }
        _ => {
            return Err(AppError::validation_field(
                "purpose",
                "Invalid media purpose.",
            ))
        }
    };

    // Enforce per-user 24-hour upload quota
    let recent_count: i64 = if is_video {
        sqlx::query_scalar(
            r#"
            SELECT COUNT(*) FROM media_assets
            WHERE user_id = $1
              AND purpose IN ('post_video', 'chat_video')
              AND created_at > NOW() - INTERVAL '24 hours'
            "#,
        )
        .bind(auth.user_id)
        .fetch_one(&state.db)
        .await?
    } else {
        sqlx::query_scalar(
            r#"
            SELECT COUNT(*) FROM media_assets
            WHERE user_id = $1
              AND purpose IN ('post_image', 'chat_image')
              AND created_at > NOW() - INTERVAL '24 hours'
            "#,
        )
        .bind(auth.user_id)
        .fetch_one(&state.db)
        .await?
    };

    let limit = if is_video {
        QUOTA_VIDEOS_24H
    } else {
        QUOTA_IMAGES_24H
    };
    if recent_count >= limit {
        return Err(AppError::RateLimited(format!(
            "24-hour upload limit ({limit}) reached for this media type."
        )));
    }

    if !state.config.is_s3_configured() {
        return Err(AppError::Internal(
            "Object storage credentials are not configured.".to_string(),
        ));
    }

    let media_id = format!("med_{}", Uuid::new_v4().simple());
    let r2_key = format!("uploads/{}/{}.{}", auth.user_id, media_id, ext);
    let public_url = build_public_url(&state, &r2_key);

    let presign_cfg = PresigningConfig::expires_in(Duration::from_secs(600))
        .map_err(|e| AppError::Internal(format!("Presign config error: {e}")))?;

    let presigned = state
        .s3
        .put_object()
        .bucket(&state.config.s3_bucket)
        .key(&r2_key)
        .content_type(&req.content_type)
        .content_length(req.size_bytes)
        .presigned(presign_cfg)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to generate presigned URL: {e}")))?;

    sqlx::query(
        r#"
        INSERT INTO media_assets (id, user_id, purpose, r2_key, public_url, content_type, size_bytes)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        "#,
    )
    .bind(&media_id)
    .bind(auth.user_id)
    .bind(&req.purpose)
    .bind(&r2_key)
    .bind(&public_url)
    .bind(&req.content_type)
    .bind(req.size_bytes)
    .execute(&state.db)
    .await?;

    Ok(Json(PresignResponse {
        media_id,
        upload_url: presigned.uri().to_string(),
        public_url,
    }))
}

#[derive(Debug, Serialize)]
struct WhisperAudioResponse {
    media_id: String,
    audio_url: String,
    duration_seconds: i32,
    duration_label: String,
    waveform_bars: Vec<f64>,
}

struct TempDirGuard {
    path: PathBuf,
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

async fn upload_whisper_audio(
    auth: AuthUser,
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> AppResult<Json<WhisperAudioResponse>> {
    let recent_audio_count: i64 = sqlx::query_scalar(
        r#"
        SELECT COUNT(*) FROM media_assets
        WHERE user_id = $1
          AND purpose = 'whisper_audio'
          AND created_at > NOW() - INTERVAL '24 hours'
        "#,
    )
    .bind(auth.user_id)
    .fetch_one(&state.db)
    .await?;

    if recent_audio_count >= QUOTA_AUDIO_24H {
        return Err(AppError::RateLimited(format!(
            "24-hour whisper audio upload limit ({QUOTA_AUDIO_24H}) reached."
        )));
    }

    let mut mask = "neutralShift".to_string();
    let mut duration_seconds: Option<i32> = None;
    let mut file_bytes: Option<Vec<u8>> = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::validation(format!("Invalid multipart payload: {e}")))?
    {
        let name = field.name().unwrap_or("").to_string();
        match name.as_str() {
            "mask" => {
                mask = field.text().await.unwrap_or_default().trim().to_string();
            }
            "duration_seconds" => {
                let raw = field.text().await.unwrap_or_default();
                duration_seconds = raw.trim().parse::<i32>().ok();
            }
            "file" => {
                let data = field
                    .bytes()
                    .await
                    .map_err(|e| AppError::validation(format!("Failed to read audio file: {e}")))?;
                if data.len() > MAX_WHISPER_AUDIO_BYTES {
                    return Err(AppError::validation_field(
                        "file",
                        "Whisper audio exceeds the 1.5 MB upload limit.",
                    ));
                }
                file_bytes = Some(data.to_vec());
            }
            _ => {}
        }
    }

    let raw_bytes = file_bytes
        .filter(|b| !b.is_empty())
        .ok_or_else(|| AppError::validation_field("file", "Audio file is required."))?;

    let duration = duration_seconds.unwrap_or(0);
    if !(1..=45).contains(&duration) {
        return Err(AppError::validation_field(
            "duration_seconds",
            "Whisper audio duration must be between 1 and 45 seconds.",
        ));
    }

    let audio_filter = match mask.as_str() {
        "deepShadow" => "asetrate=44100*0.78,aresample=44100,atempo=1.282,lowpass=f=3200",
        "highHelium" => "asetrate=44100*1.28,aresample=44100,atempo=0.781",
        "neutralShift" => "asetrate=44100*0.92,aresample=44100,atempo=1.087",
        "robotic" => "asetrate=44100*0.95,aresample=44100,atempo=1.052,tremolo=f=38:d=0.65,highpass=f=220,lowpass=f=3400",
        _ => {
            return Err(AppError::validation_field(
                "mask",
                "Invalid voice mask. Expected deepShadow, highHelium, neutralShift, or robotic.",
            ))
        }
    };

    if !is_valid_audio_magic(&raw_bytes) {
        return Err(AppError::validation_field(
            "file",
            "Uploaded file does not match a valid audio container format (m4a, aac, opus, ogg, mp3, wav).",
        ));
    }

    if !state.config.is_s3_configured() {
        return Err(AppError::Internal(
            "Object storage credentials are not configured.".to_string(),
        ));
    }

    let work_dir = std::env::temp_dir().join(format!("trashly_audio_{}", Uuid::new_v4()));
    fs::create_dir_all(&work_dir)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to create temp audio dir: {e}")))?;
    let _guard = TempDirGuard {
        path: work_dir.clone(),
    };

    let input_path = work_dir.join("input.bin");
    let output_path = work_dir.join("modulated.m4a");
    let pcm_path = work_dir.join("waveform.s16");

    fs::write(&input_path, &raw_bytes)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to write temp audio: {e}")))?;

    // Guard ffmpeg execution with global Semaphore(2)
    let _permit = state
        .ffmpeg_sem
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| AppError::Internal("Audio processing semaphore closed".to_string()))?;

    let encode_status = Command::new("ffmpeg")
        .arg("-y")
        .arg("-v")
        .arg("error")
        .arg("-i")
        .arg(&input_path)
        .arg("-vn")
        .arg("-af")
        .arg(audio_filter)
        .arg("-c:a")
        .arg("aac")
        .arg("-b:a")
        .arg("64k")
        .arg("-ac")
        .arg("1")
        .arg("-movflags")
        .arg("+faststart")
        .arg(&output_path)
        .output()
        .await
        .map_err(|e| AppError::Internal(format!("Failed to invoke ffmpeg: {e}")))?;

    if !encode_status.status.success() {
        let stderr = String::from_utf8_lossy(&encode_status.stderr);
        return Err(AppError::validation_field(
            "file",
            format!("Audio modulation failed: {stderr}"),
        ));
    }

    // Extract mono 8kHz s16le PCM to compute 26 normalized RMS waveform bars
    let pcm_status = Command::new("ffmpeg")
        .arg("-y")
        .arg("-v")
        .arg("error")
        .arg("-i")
        .arg(&output_path)
        .arg("-f")
        .arg("s16le")
        .arg("-ac")
        .arg("1")
        .arg("-ar")
        .arg("8000")
        .arg(&pcm_path)
        .output()
        .await
        .map_err(|e| AppError::Internal(format!("Failed to invoke ffmpeg for waveform: {e}")))?;

    drop(_permit);

    let waveform_bars = if pcm_status.status.success() {
        let pcm_bytes = fs::read(&pcm_path).await.unwrap_or_default();
        compute_rms_waveform(&pcm_bytes, 26)
    } else {
        vec![0.35; 26]
    };

    let modulated_bytes = fs::read(&output_path)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to read modulated audio: {e}")))?;
    let modulated_size = modulated_bytes.len() as i64;

    let media_id = format!("aud_{}", Uuid::new_v4().simple());
    let r2_key = format!("whispers/{}/{}.m4a", auth.user_id, media_id);
    let audio_url = build_public_url(&state, &r2_key);

    state
        .s3
        .put_object()
        .bucket(&state.config.s3_bucket)
        .key(&r2_key)
        .content_type("audio/mp4")
        .body(ByteStream::from(modulated_bytes))
        .send()
        .await
        .map_err(|e| AppError::Internal(format!("Failed to upload modulated audio to R2: {e}")))?;

    sqlx::query(
        r#"
        INSERT INTO media_assets (
            id, user_id, purpose, r2_key, public_url, content_type,
            size_bytes, duration_seconds, voice_mask, waveform_bars
        )
        VALUES ($1, $2, 'whisper_audio', $3, $4, 'audio/mp4', $5, $6, $7, $8)
        "#,
    )
    .bind(&media_id)
    .bind(auth.user_id)
    .bind(&r2_key)
    .bind(&audio_url)
    .bind(modulated_size)
    .bind(duration)
    .bind(&mask)
    .bind(&waveform_bars)
    .execute(&state.db)
    .await?;

    Ok(Json(WhisperAudioResponse {
        media_id,
        audio_url,
        duration_seconds: duration,
        duration_label: format_duration_label(duration),
        waveform_bars,
    }))
}

#[derive(Debug, Serialize)]
struct AudioStreamResponse {
    stream_url: String,
}

async fn get_audio_stream_url(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(media_id): Path<String>,
) -> AppResult<Json<AudioStreamResponse>> {
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT r2_key, public_url FROM media_assets WHERE id = $1 AND purpose = 'whisper_audio'",
    )
    .bind(&media_id)
    .fetch_optional(&state.db)
    .await?;

    let Some((r2_key, public_url)) = row else {
        return Err(AppError::NotFound("Audio asset not found.".to_string()));
    };

    let stream_url = if !state.config.media_public_base_url.is_empty() {
        public_url
    } else {
        let presign_cfg = PresigningConfig::expires_in(Duration::from_secs(900))
            .map_err(|e| AppError::Internal(format!("Presign error: {e}")))?;
        let presigned = state
            .s3
            .get_object()
            .bucket(&state.config.s3_bucket)
            .key(&r2_key)
            .presigned(presign_cfg)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to sign audio URL: {e}")))?;
        presigned.uri().to_string()
    };

    Ok(Json(AudioStreamResponse { stream_url }))
}

fn build_public_url(state: &AppState, r2_key: &str) -> String {
    if !state.config.media_public_base_url.is_empty() {
        format!("{}/{}", state.config.media_public_base_url, r2_key)
    } else if !state.config.s3_endpoint_url.is_empty() {
        format!(
            "{}/{}/{}",
            state.config.s3_endpoint_url.trim_end_matches('/'),
            state.config.s3_bucket,
            r2_key
        )
    } else {
        format!("https://{}.s3.amazonaws.com/{}", state.config.s3_bucket, r2_key)
    }
}

fn is_valid_audio_magic(bytes: &[u8]) -> bool {
    if bytes.len() < 8 {
        return false;
    }
    // ISO BMFF (M4A / MP4): "ftyp" at offset 4
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        return true;
    }
    // Ogg / Opus
    if bytes.starts_with(b"OggS") {
        return true;
    }
    // RIFF / WAVE
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WAVE" {
        return true;
    }
    // WebM / Matroska EBML
    if bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        return true;
    }
    // ID3 MP3
    if bytes.starts_with(b"ID3") {
        return true;
    }
    // AAC ADTS / MP3 frame sync (0xFFFx)
    if bytes[0] == 0xFF && (bytes[1] & 0xE0) == 0xE0 {
        return true;
    }
    // FLAC
    if bytes.starts_with(b"fLaC") {
        return true;
    }
    false
}

fn compute_rms_waveform(pcm_bytes: &[u8], bars: usize) -> Vec<f64> {
    let sample_count = pcm_bytes.len() / 2;
    if sample_count == 0 || bars == 0 {
        return vec![0.25; bars.max(22)];
    }

    let chunk_size = (sample_count / bars).max(1);
    let mut raw_rms = Vec::with_capacity(bars);

    for i in 0..bars {
        let start = i * chunk_size;
        if start >= sample_count {
            raw_rms.push(0.0);
            continue;
        }
        let end = ((i + 1) * chunk_size).min(sample_count);
        let mut sum_sq = 0.0_f64;
        let mut count = 0_usize;
        for s in start..end {
            let idx = s * 2;
            let sample = i16::from_le_bytes([pcm_bytes[idx], pcm_bytes[idx + 1]]) as f64 / 32768.0;
            sum_sq += sample * sample;
            count += 1;
        }
        let rms = if count > 0 {
            (sum_sq / count as f64).sqrt()
        } else {
            0.0
        };
        raw_rms.push(rms);
    }

    let max_val = raw_rms
        .iter()
        .copied()
        .fold(0.0_f64, f64::max)
        .max(1e-4);

    raw_rms
        .into_iter()
        .map(|v| ((v / max_val) * 0.88 + 0.12).clamp(0.12, 1.0))
        .collect()
}
