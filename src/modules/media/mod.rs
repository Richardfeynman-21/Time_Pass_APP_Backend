use std::{
    io::SeekFrom,
    path::{Component, Path as FsPath, PathBuf},
    time::Duration,
};

use aws_sdk_s3::{
    presigning::PresigningConfig,
    primitives::ByteStream,
};
use axum::{
    body::Body,
    extract::{Multipart, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::Response,
    routing::{get, post, put},
    Json, Router,
};
use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt},
    process::Command,
};
use tokio_util::io::ReaderStream;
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
        .route("/media/local-upload/{media_id}", put(upload_local_media))
        .route("/media/files/{media_id}", get(serve_local_media))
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
    headers: HeaderMap,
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

    let media_id = format!("med_{}", Uuid::new_v4().simple());
    let r2_key = format!("uploads/{}/{}.{}", auth.user_id, media_id, ext);

    let (upload_url, public_url) = if state.config.is_s3_configured() {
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

        (presigned.uri().to_string(), public_url)
    } else {
        let base_url = resolve_server_base_url(&state, &headers);
        let exp = Utc::now().timestamp() + 600;
        let sig = sign_local_upload(
            &state.config.jwt_secret,
            &media_id,
            exp,
            &req.content_type,
            req.size_bytes,
        );
        (
            format!("{base_url}/api/v1/media/local-upload/{media_id}?exp={exp}&sig={sig}"),
            format!("{base_url}/api/v1/media/files/{media_id}"),
        )
    };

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
        upload_url,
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
    headers: HeaderMap,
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
    let audio_url = if state.config.is_s3_configured() {
        let url = build_public_url(&state, &r2_key);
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
        url
    } else {
        write_local_media_file(&state.config.local_media_dir, &r2_key, &modulated_bytes).await?;
        let base_url = resolve_server_base_url(&state, &headers);
        format!("{base_url}/api/v1/media/files/{media_id}")
    };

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

    let stream_url = if !state.config.is_s3_configured()
        || !state.config.media_public_base_url.is_empty()
    {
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

pub fn build_public_url(state: &AppState, r2_key: &str) -> String {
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

#[derive(Debug, Deserialize)]
struct LocalUploadQuery {
    exp: i64,
    sig: String,
}

async fn upload_local_media(
    State(state): State<AppState>,
    Path(media_id): Path<String>,
    Query(q): Query<LocalUploadQuery>,
    body: Bytes,
) -> AppResult<StatusCode> {
    if Utc::now().timestamp() > q.exp {
        return Err(AppError::Unauthorized("Upload URL has expired.".to_string()));
    }

    let row: Option<(String, String, i64)> = sqlx::query_as(
        "SELECT r2_key, content_type, size_bytes FROM media_assets WHERE id = $1",
    )
    .bind(&media_id)
    .fetch_optional(&state.db)
    .await?;

    let Some((r2_key, content_type, expected_size)) = row else {
        return Err(AppError::NotFound("Media asset not found.".to_string()));
    };

    if !verify_local_upload(
        &state.config.jwt_secret,
        &media_id,
        q.exp,
        &content_type,
        expected_size,
        &q.sig,
    ) {
        return Err(AppError::Unauthorized(
            "Invalid upload signature.".to_string(),
        ));
    }

    if body.is_empty() || body.len() as i64 > expected_size || body.len() as i64 > MAX_VIDEO_BYTES {
        return Err(AppError::validation_field(
            "file",
            "Uploaded media payload does not match allowed size.",
        ));
    }

    write_local_media_file(&state.config.local_media_dir, &r2_key, &body).await?;
    Ok(StatusCode::OK)
}

async fn serve_local_media(
    State(state): State<AppState>,
    Path(media_id): Path<String>,
    headers: HeaderMap,
) -> AppResult<Response> {
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT r2_key, content_type FROM media_assets WHERE id = $1",
    )
    .bind(&media_id)
    .fetch_optional(&state.db)
    .await?;

    let Some((r2_key, content_type)) = row else {
        return Err(AppError::NotFound("Media not found.".to_string()));
    };

    let path = resolve_local_media_path(&state.config.local_media_dir, &r2_key)
        .ok_or_else(|| AppError::NotFound("Media not found.".to_string()))?;

    let mut file = fs::File::open(&path)
        .await
        .map_err(|_| AppError::NotFound("Media file not found.".to_string()))?;
    let file_size = file
        .metadata()
        .await
        .map_err(|e| AppError::Internal(format!("Failed to stat media file: {e}")))?
        .len();

    let content_type_hdr = HeaderValue::from_str(&content_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));

    if let Some(range_raw) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some((start, end)) = parse_byte_range(range_raw, file_size) {
            let chunk_len = end - start + 1;
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(|e| AppError::Internal(format!("Failed to seek media file: {e}")))?;

            let stream = ReaderStream::new(file.take(chunk_len));
            let mut resp = Response::new(Body::from_stream(stream));
            *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
            let resp_headers = resp.headers_mut();
            resp_headers.insert(header::CONTENT_TYPE, content_type_hdr);
            resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            resp_headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=86400"),
            );
            if let Ok(len_val) = HeaderValue::from_str(&chunk_len.to_string()) {
                resp_headers.insert(header::CONTENT_LENGTH, len_val);
            }
            if let Ok(range_val) =
                HeaderValue::from_str(&format!("bytes {start}-{end}/{file_size}"))
            {
                resp_headers.insert(header::CONTENT_RANGE, range_val);
            }
            return Ok(resp);
        }
    }

    let stream = ReaderStream::new(file);
    let mut resp = Response::new(Body::from_stream(stream));
    *resp.status_mut() = StatusCode::OK;
    let resp_headers = resp.headers_mut();
    resp_headers.insert(header::CONTENT_TYPE, content_type_hdr);
    resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    resp_headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    if let Ok(len_val) = HeaderValue::from_str(&file_size.to_string()) {
        resp_headers.insert(header::CONTENT_LENGTH, len_val);
    }
    Ok(resp)
}

fn parse_byte_range(header_val: &str, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    let spec = header_val.trim().strip_prefix("bytes=")?;
    let (start_str, end_str) = spec.split_once('-')?;
    if start_str.is_empty() {
        let suffix: u64 = end_str.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        Some((start, total - 1))
    } else {
        let start: u64 = start_str.parse().ok()?;
        if start >= total {
            return None;
        }
        let end = if end_str.is_empty() {
            total - 1
        } else {
            end_str.parse::<u64>().ok()?.min(total - 1)
        };
        if end < start {
            return None;
        }
        Some((start, end))
    }
}

pub fn resolve_server_base_url(state: &AppState, headers: &HeaderMap) -> String {
    if !state.config.public_base_url.is_empty() {
        return state.config.public_base_url.clone();
    }

    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| *s == "http" || *s == "https")
        .unwrap_or("http");

    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(header::HOST))
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| format!("127.0.0.1:{}", state.config.port));

    format!("{scheme}://{host}")
}

/// Safely resolves a relative object key inside `base_dir`, rejecting traversal components.
pub fn resolve_local_media_path(base_dir: &str, object_key: &str) -> Option<PathBuf> {
    if object_key.trim().is_empty() || object_key.contains('\\') {
        return None;
    }
    let rel = FsPath::new(object_key);
    if rel.is_absolute() {
        return None;
    }
    let mut out = PathBuf::from(base_dir);
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) => out.push(seg),
            _ => return None,
        }
    }
    Some(out)
}

pub async fn write_local_media_file(base_dir: &str, object_key: &str, bytes: &[u8]) -> AppResult<()> {
    let path = resolve_local_media_path(base_dir, object_key)
        .ok_or_else(|| AppError::Internal("Invalid local media path".to_string()))?;

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .await
            .map_err(|e| AppError::Internal(format!("Failed to create media dir: {e}")))?;
    }

    let tmp_path = path.with_extension("tmp");
    fs::write(&tmp_path, bytes)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to write local media file: {e}")))?;
    fs::rename(&tmp_path, &path)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to persist local media file: {e}")))?;
    Ok(())
}

/// Deletes a locally stored media file if present (ignores missing files).
pub async fn delete_local_media_file(base_dir: &str, object_key: &str) {
    if let Some(path) = resolve_local_media_path(base_dir, object_key) {
        let _ = fs::remove_file(path).await;
    }
}

/// Spawns background deletion for stored S3/R2 or local media object keys.
pub fn spawn_media_object_cleanup(state: &AppState, object_keys: Vec<String>) {
    if object_keys.is_empty() {
        return;
    }
    if state.config.is_s3_configured() {
        let s3 = state.s3.clone();
        let bucket = state.config.s3_bucket.clone();
        tokio::spawn(async move {
            for key in object_keys {
                let _ = s3.delete_object().bucket(&bucket).key(&key).send().await;
            }
        });
    } else {
        let local_dir = state.config.local_media_dir.clone();
        tokio::spawn(async move {
            for key in object_keys {
                delete_local_media_file(&local_dir, &key).await;
            }
        });
    }
}

pub fn hmac_sha256(secret: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if secret.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(secret);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    outer.finalize().into()
}

pub fn sign_local_upload(
    secret: &str,
    media_id: &str,
    exp: i64,
    content_type: &str,
    size_bytes: i64,
) -> String {
    let payload = format!("{media_id}:{exp}:{content_type}:{size_bytes}");
    let mac = hmac_sha256(secret.as_bytes(), payload.as_bytes());
    hex::encode(mac)
}

fn verify_local_upload(
    secret: &str,
    media_id: &str,
    exp: i64,
    content_type: &str,
    size_bytes: i64,
    provided_hex: &str,
) -> bool {
    let Ok(provided) = hex::decode(provided_hex.trim()) else {
        return false;
    };
    let expected = sign_local_upload(secret, media_id, exp, content_type, size_bytes);
    let Ok(expected_bytes) = hex::decode(expected) else {
        return false;
    };
    if provided.len() != expected_bytes.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in provided.iter().zip(expected_bytes.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_upload_hmac_roundtrip_and_tamper_rejection() {
        let sig = sign_local_upload("super-secret", "med_123", 1_900_000_000, "image/jpeg", 4096);
        assert!(verify_local_upload(
            "super-secret",
            "med_123",
            1_900_000_000,
            "image/jpeg",
            4096,
            &sig
        ));
        assert!(!verify_local_upload(
            "super-secret",
            "med_999",
            1_900_000_000,
            "image/jpeg",
            4096,
            &sig
        ));
        assert!(!verify_local_upload(
            "wrong-secret",
            "med_123",
            1_900_000_000,
            "image/jpeg",
            4096,
            &sig
        ));
    }

    #[test]
    fn local_media_path_blocks_traversal() {
        assert!(resolve_local_media_path("./storage/media", "../../etc/passwd").is_none());
        assert!(resolve_local_media_path("./storage/media", "/abs/path.jpg").is_none());
        assert!(resolve_local_media_path("./storage/media", "uploads/u1/med_1.jpg").is_some());
    }

    #[test]
    fn byte_range_parsing_handles_standard_and_suffix_ranges() {
        assert_eq!(parse_byte_range("bytes=0-499", 1000), Some((0, 499)));
        assert_eq!(parse_byte_range("bytes=500-", 1000), Some((500, 999)));
        assert_eq!(parse_byte_range("bytes=-200", 1000), Some((800, 999)));
        assert_eq!(parse_byte_range("bytes=1000-", 1000), None);
    }
}
