use std::{
    collections::BTreeMap,
    io::SeekFrom,
    path::{Component, Path, PathBuf},
    sync::OnceLock,
    time::SystemTime,
};

use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::Response,
    routing::get,
    Json, Router,
};
use chrono::{DateTime, SecondsFormat, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt},
};
use tokio_util::io::ReaderStream;

use crate::{
    error::{AppError, AppResult},
    middleware::auth::AuthUser,
    state::AppState,
};

const DEFAULT_BUNDLE_ID: &str = "nitw_campus_map";
const DEFAULT_CAMPUS_NAME: &str = "NIT Warangal";
const DEFAULT_RENDER_FORMAT: &str = "geojson";
const DEFAULT_ENTRY_FILE: &str = "campus_layers.geojson";
const DEFAULT_STYLE_FILE: &str = "style.json";
const DEFAULT_MIN_APP_VERSION: &str = "1.0.0";
const MANIFEST_FILENAME: &str = "manifest.json";

#[derive(Debug, Clone)]
struct CachedZipDigest {
    size_bytes: u64,
    modified: Option<SystemTime>,
    sha256: String,
}

fn digest_cache() -> &'static DashMap<PathBuf, CachedZipDigest> {
    static CACHE: OnceLock<DashMap<PathBuf, CachedZipDigest>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/campus/map/manifest", get(get_map_manifest))
        .route("/campus/map/bundle", get(download_map_bundle))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MapBounds {
    pub north: f64,
    pub south: f64,
    pub east: f64,
    pub west: f64,
}

impl Default for MapBounds {
    fn default() -> Self {
        Self {
            north: 18.016661,
            south: 17.960446,
            east: 79.559875,
            west: 79.515247,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MapCenter {
    pub lat: f64,
    pub lng: f64,
}

impl Default for MapCenter {
    fn default() -> Self {
        Self {
            lat: 17.988554,
            lng: 79.537561,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CampusMapManifest {
    pub bundle_id: String,
    pub version: u32,
    pub campus_name: String,
    pub render_format: String,
    pub entry_file: String,
    pub style_file: String,
    pub download_url: String,
    pub requires_auth: bool,
    pub size_bytes: u64,
    pub sha256: String,
    pub updated_at: String,
    pub min_app_version: String,
    pub bounds: MapBounds,
    pub center: MapCenter,
    pub file_checksums: BTreeMap<String, String>,
}

/// Optional metadata file placed at `<CAMPUS_MAPS_DIR>/manifest.json`.
/// `size_bytes`, `sha256`, and `updated_at` are derived from the local `.zip`
/// archive when serving directly from disk.
#[derive(Debug, Clone, Default, Deserialize)]
struct ManifestFileConfig {
    bundle_id: Option<String>,
    version: Option<u32>,
    bundle_file: Option<String>,
    campus_name: Option<String>,
    render_format: Option<String>,
    entry_file: Option<String>,
    style_file: Option<String>,
    download_url: Option<String>,
    requires_auth: Option<bool>,
    size_bytes: Option<u64>,
    sha256: Option<String>,
    updated_at: Option<String>,
    min_app_version: Option<String>,
    bounds: Option<MapBounds>,
    center: Option<MapCenter>,
    file_checksums: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Clone)]
struct DiscoveredZipBundle {
    version: u32,
    filename: String,
    path: PathBuf,
}

#[derive(Debug, Deserialize)]
struct MapBundleQuery {
    version: Option<u32>,
}

async fn get_map_manifest(
    _auth: AuthUser,
    State(state): State<AppState>,
) -> AppResult<Json<CampusMapManifest>> {
    let manifest = resolve_latest_manifest(Path::new(&state.config.campus_maps_dir)).await?;
    Ok(Json(manifest))
}

async fn download_map_bundle(
    _auth: AuthUser,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<MapBundleQuery>,
) -> AppResult<Response> {
    if matches!(q.version, Some(0)) {
        return Err(AppError::validation_field(
            "version",
            "Map bundle version must be a positive integer.",
        ));
    }

    let maps_dir = Path::new(&state.config.campus_maps_dir);
    let cfg = load_manifest_config(maps_dir).await;
    let bundles = discover_zip_bundles(maps_dir, cfg.as_ref()).await?;

    let target_bundle = match q.version {
        Some(v) => bundles.into_iter().find(|b| b.version == v),
        None => bundles.into_iter().max_by_key(|b| b.version),
    };

    if let Some(bundle) = target_bundle {
        let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
        return build_zip_bundle_response(&bundle, range_hdr).await;
    }

    // If no local zip exists for this version, allow 302 redirect when manifest.json
    // explicitly configures an external R2/S3/CDN download URL for that version.
    if let Some(cfg) = cfg {
        let matches_version = match (q.version, cfg.version) {
            (Some(req_v), Some(cfg_v)) => req_v == cfg_v,
            (None, Some(_)) => true,
            _ => false,
        };
        if matches_version {
            if let Some(url) = cfg.download_url.as_deref().map(str::trim) {
                if is_external_http_url(url) {
                    if let Ok(loc) = HeaderValue::from_str(url) {
                        let mut resp = Response::new(Body::empty());
                        *resp.status_mut() = StatusCode::FOUND;
                        resp.headers_mut().insert(header::LOCATION, loc);
                        return Ok(resp);
                    }
                }
            }
        }
    }

    let msg = match q.version {
        Some(v) => format!("Campus map bundle version {v} not found."),
        None => "No published campus map bundle is currently available.".to_string(),
    };
    Err(AppError::NotFound(msg))
}

async fn resolve_latest_manifest(maps_dir: &Path) -> AppResult<CampusMapManifest> {
    let cfg = load_manifest_config(maps_dir).await;
    let bundles = discover_zip_bundles(maps_dir, cfg.as_ref()).await?;

    let latest_local = bundles.into_iter().max_by_key(|b| b.version);

    let Some(bundle) = latest_local else {
        // Support manifest-only external R2/CDN hosting when no local zip is stored.
        if let Some(cfg) = cfg {
            if let (Some(version), Some(url), Some(size_bytes), Some(sha256)) = (
                cfg.version.filter(|&v| v >= 1),
                cfg.download_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|u| !u.is_empty()),
                cfg.size_bytes,
                cfg.sha256
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
            ) {
                if is_external_http_url(url) {
                    let requires_auth = cfg.requires_auth.unwrap_or(false);
                    return Ok(build_manifest_from_config(
                        Some(&cfg),
                        version,
                        url.to_string(),
                        requires_auth,
                        size_bytes,
                        sha256.to_lowercase(),
                        cfg.updated_at
                            .clone()
                            .unwrap_or_else(|| format_utc_rfc3339(Utc::now())),
                    ));
                }
            }
        }

        return Err(AppError::NotFound(
            "No published campus map bundle is currently available.".to_string(),
        ));
    };

    let (size_bytes, modified, sha256) = compute_file_digest_cached(&bundle.path).await?;
    let cfg_matches_version = cfg
        .as_ref()
        .and_then(|c| c.version)
        .is_some_and(|v| v == bundle.version);

    let (download_url, requires_auth) = if cfg_matches_version {
        match cfg
            .as_ref()
            .and_then(|c| c.download_url.as_deref())
            .map(str::trim)
            .filter(|u| !u.is_empty())
        {
            Some(url) if is_external_http_url(url) => (
                url.to_string(),
                cfg.as_ref().and_then(|c| c.requires_auth).unwrap_or(false),
            ),
            Some(url) => (
                url.to_string(),
                cfg.as_ref().and_then(|c| c.requires_auth).unwrap_or(true),
            ),
            None => (format!("/campus/map/bundle?version={}", bundle.version), true),
        }
    } else {
        (format!("/campus/map/bundle?version={}", bundle.version), true)
    };

    let updated_at = if cfg_matches_version {
        cfg.as_ref()
            .and_then(|c| c.updated_at.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    } else {
        None
    }
    .unwrap_or_else(|| {
        let dt = modified
            .map(DateTime::<Utc>::from)
            .unwrap_or_else(Utc::now);
        format_utc_rfc3339(dt)
    });

    Ok(build_manifest_from_config(
        cfg.as_ref(),
        bundle.version,
        download_url,
        requires_auth,
        size_bytes,
        sha256,
        updated_at,
    ))
}

fn build_manifest_from_config(
    cfg: Option<&ManifestFileConfig>,
    version: u32,
    download_url: String,
    requires_auth: bool,
    size_bytes: u64,
    sha256: String,
    updated_at: String,
) -> CampusMapManifest {
    let cfg_matches_version = cfg.and_then(|c| c.version).is_some_and(|v| v == version);

    let pick_str = |opt: Option<&String>, default: &str| -> String {
        opt.map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default)
            .to_string()
    };

    CampusMapManifest {
        bundle_id: pick_str(cfg.and_then(|c| c.bundle_id.as_ref()), DEFAULT_BUNDLE_ID),
        version,
        campus_name: pick_str(
            cfg.and_then(|c| c.campus_name.as_ref()),
            DEFAULT_CAMPUS_NAME,
        ),
        render_format: pick_str(
            cfg.and_then(|c| c.render_format.as_ref()),
            DEFAULT_RENDER_FORMAT,
        ),
        entry_file: pick_str(cfg.and_then(|c| c.entry_file.as_ref()), DEFAULT_ENTRY_FILE),
        style_file: pick_str(cfg.and_then(|c| c.style_file.as_ref()), DEFAULT_STYLE_FILE),
        download_url,
        requires_auth,
        size_bytes,
        sha256,
        updated_at,
        min_app_version: pick_str(
            cfg.and_then(|c| c.min_app_version.as_ref()),
            DEFAULT_MIN_APP_VERSION,
        ),
        bounds: cfg
            .and_then(|c| c.bounds.clone())
            .unwrap_or_default(),
        center: cfg
            .and_then(|c| c.center.clone())
            .unwrap_or_default(),
        file_checksums: if cfg_matches_version {
            cfg.and_then(|c| c.file_checksums.clone())
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        },
    }
}

async fn load_manifest_config(maps_dir: &Path) -> Option<ManifestFileConfig> {
    let path = maps_dir.join(MANIFEST_FILENAME);
    let raw = fs::read_to_string(&path).await.ok()?;
    match serde_json::from_str::<ManifestFileConfig>(&raw) {
        Ok(cfg) => Some(cfg),
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "Ignoring invalid campus map manifest.json");
            None
        }
    }
}

async fn discover_zip_bundles(
    maps_dir: &Path,
    cfg: Option<&ManifestFileConfig>,
) -> AppResult<Vec<DiscoveredZipBundle>> {
    let mut by_version: BTreeMap<u32, DiscoveredZipBundle> = BTreeMap::new();

    if let Ok(mut entries) = fs::read_dir(maps_dir).await {
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| AppError::Internal(format!("Failed to read campus maps directory: {e}")))?
        {
            let file_type = match entry.file_type().await {
                Ok(ft) => ft,
                Err(_) => continue,
            };
            if !file_type.is_file() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(ToString::to_string) else {
                continue;
            };
            if let Some(version) = parse_zip_version(&name) {
                by_version.insert(
                    version,
                    DiscoveredZipBundle {
                        version,
                        filename: name,
                        path: entry.path(),
                    },
                );
            }
        }
    }

    // Allow manifest.json to map an explicit safe filename to a version
    // (e.g. "version": 1, "bundle_file": "nitw_map.zip").
    if let (Some(version), Some(filename)) = (
        cfg.and_then(|c| c.version).filter(|&v| v >= 1),
        cfg.and_then(|c| c.bundle_file.as_deref()).map(str::trim),
    ) {
        if is_safe_zip_filename(filename) {
            let explicit_path = maps_dir.join(filename);
            if fs::metadata(&explicit_path)
                .await
                .is_ok_and(|m| m.is_file())
            {
                by_version.insert(
                    version,
                    DiscoveredZipBundle {
                        version,
                        filename: filename.to_string(),
                        path: explicit_path,
                    },
                );
            }
        }
    }

    Ok(by_version.into_values().collect())
}

async fn build_zip_bundle_response(
    bundle: &DiscoveredZipBundle,
    range_header: Option<&str>,
) -> AppResult<Response> {
    let mut file = fs::File::open(&bundle.path)
        .await
        .map_err(|_| AppError::NotFound(format!("Campus map bundle version {} not found.", bundle.version)))?;

    let metadata = file
        .metadata()
        .await
        .map_err(|e| AppError::Internal(format!("Failed to stat campus map bundle: {e}")))?;
    let file_size = metadata.len();

    let sha256 = compute_file_digest_cached(&bundle.path)
        .await
        .ok()
        .map(|(_, _, h)| h);

    let parsed_range = match range_header {
        Some(raw) => parse_byte_range(raw, file_size),
        None => RangeParseResult::Ignore,
    };

    match parsed_range {
        RangeParseResult::Unsatisfiable => {
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
            let hdrs = resp.headers_mut();
            hdrs.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            if let Ok(cr) = HeaderValue::from_str(&format!("bytes */{file_size}")) {
                hdrs.insert(header::CONTENT_RANGE, cr);
            }
            Ok(resp)
        }
        RangeParseResult::Satisfiable { start, end } => {
            let chunk_len = end - start + 1;
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(|e| AppError::Internal(format!("Failed to seek campus map bundle: {e}")))?;

            let stream = ReaderStream::new(file.take(chunk_len));
            let mut resp = Response::new(Body::from_stream(stream));
            *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
            apply_common_bundle_headers(resp.headers_mut(), &bundle.filename, chunk_len, sha256.as_deref());
            if let Ok(cr) = HeaderValue::from_str(&format!("bytes {start}-{end}/{file_size}")) {
                resp.headers_mut().insert(header::CONTENT_RANGE, cr);
            }
            Ok(resp)
        }
        RangeParseResult::Ignore => {
            let stream = ReaderStream::new(file);
            let mut resp = Response::new(Body::from_stream(stream));
            *resp.status_mut() = StatusCode::OK;
            apply_common_bundle_headers(resp.headers_mut(), &bundle.filename, file_size, sha256.as_deref());
            Ok(resp)
        }
    }
}

fn apply_common_bundle_headers(
    headers: &mut HeaderMap,
    filename: &str,
    content_length: u64,
    sha256: Option<&str>,
) {
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=3600"),
    );
    if let Ok(len_val) = HeaderValue::from_str(&content_length.to_string()) {
        headers.insert(header::CONTENT_LENGTH, len_val);
    }
    if let Ok(disp) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
        headers.insert(header::CONTENT_DISPOSITION, disp);
    }
    if let Some(hash) = sha256 {
        if let Ok(etag) = HeaderValue::from_str(&format!("\"{hash}\"")) {
            headers.insert(header::ETAG, etag);
        }
    }
}

async fn compute_file_digest_cached(path: &Path) -> AppResult<(u64, Option<SystemTime>, String)> {
    let meta = fs::metadata(path)
        .await
        .map_err(|e| AppError::Internal(format!("Failed to stat campus map file: {e}")))?;
    let size_bytes = meta.len();
    let modified = meta.modified().ok();

    if let Some(cached) = digest_cache().get(path) {
        if cached.size_bytes == size_bytes && cached.modified == modified {
            return Ok((size_bytes, modified, cached.sha256.clone()));
        }
    }

    let owned_path = path.to_path_buf();
    let sha256 = tokio::task::spawn_blocking(move || -> Result<String, std::io::Error> {
        use std::io::Read;
        let mut file = std::fs::File::open(&owned_path)?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(hex::encode(hasher.finalize()))
    })
    .await
    .map_err(|e| AppError::Internal(format!("Failed to join map hashing task: {e}")))?
    .map_err(|e| AppError::Internal(format!("Failed to hash campus map bundle: {e}")))?;

    digest_cache().insert(
        path.to_path_buf(),
        CachedZipDigest {
            size_bytes,
            modified,
            sha256: sha256.clone(),
        },
    );

    Ok((size_bytes, modified, sha256))
}

/// Extracts version `N` from filenames matching `*_v<N>.zip` (case-insensitive, `N >= 1`).
fn parse_zip_version(filename: &str) -> Option<u32> {
    let len = filename.len();
    if len < 7 || !filename[len - 4..].eq_ignore_ascii_case(".zip") {
        return None;
    }
    let stem = &filename[..len - 4];
    let idx = stem.rfind("_v").or_else(|| stem.rfind("_V"))?;
    let digits = &stem[idx + 2..];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let version = digits.parse::<u32>().ok()?;
    (version >= 1).then_some(version)
}

fn is_safe_zip_filename(filename: &str) -> bool {
    if filename.is_empty()
        || filename.contains('/')
        || filename.contains('\\')
        || !filename.to_ascii_lowercase().ends_with(".zip")
    {
        return false;
    }
    let mut comps = Path::new(filename).components();
    matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
}

fn is_external_http_url(url: &str) -> bool {
    url.starts_with("https://") || url.starts_with("http://")
}

fn format_utc_rfc3339(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Secs, true)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeParseResult {
    Ignore,
    Satisfiable { start: u64, end: u64 },
    Unsatisfiable,
}

fn parse_byte_range(header_val: &str, total: u64) -> RangeParseResult {
    let trimmed = header_val.trim();
    let Some(spec) = trimmed.strip_prefix("bytes=") else {
        return RangeParseResult::Ignore;
    };
    let spec = spec.trim();
    // Multi-range requests are not supported; fall back to full 200 OK per RFC 9110.
    if spec.contains(',') {
        return RangeParseResult::Ignore;
    }
    let Some((start_str, end_str)) = spec.split_once('-') else {
        return RangeParseResult::Ignore;
    };
    let start_str = start_str.trim();
    let end_str = end_str.trim();

    if start_str.is_empty() {
        let Ok(suffix) = end_str.parse::<u64>() else {
            return RangeParseResult::Ignore;
        };
        if total == 0 || suffix == 0 {
            return RangeParseResult::Unsatisfiable;
        }
        let start = total.saturating_sub(suffix);
        return RangeParseResult::Satisfiable {
            start,
            end: total - 1,
        };
    }

    let Ok(start) = start_str.parse::<u64>() else {
        return RangeParseResult::Ignore;
    };

    if end_str.is_empty() {
        if total == 0 || start >= total {
            return RangeParseResult::Unsatisfiable;
        }
        return RangeParseResult::Satisfiable {
            start,
            end: total - 1,
        };
    }

    let Ok(req_end) = end_str.parse::<u64>() else {
        return RangeParseResult::Ignore;
    };
    // Syntactically invalid per RFC 9110 when last-pos < first-pos.
    if req_end < start {
        return RangeParseResult::Ignore;
    }
    if total == 0 || start >= total {
        return RangeParseResult::Unsatisfiable;
    }
    RangeParseResult::Satisfiable {
        start,
        end: req_end.min(total - 1),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use uuid::Uuid;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(prefix: &str) -> Self {
            let path = std::env::temp_dir().join(format!("{prefix}_{}", Uuid::new_v4()));
            std::fs::create_dir_all(&path).expect("create temp dir");
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    #[test]
    fn parses_versioned_zip_filenames() {
        assert_eq!(parse_zip_version("campus_map_v1.zip"), Some(1));
        assert_eq!(parse_zip_version("nitw_campus_map_v12.zip"), Some(12));
        assert_eq!(parse_zip_version("CAMPUS_MAP_V3.ZIP"), Some(3));
        assert_eq!(parse_zip_version("campus_map_v0.zip"), None);
        assert_eq!(parse_zip_version("campus_map.zip"), None);
        assert_eq!(parse_zip_version("campus_map_v1.zip.tmp"), None);
        assert_eq!(parse_zip_version("campus_map_vabc.zip"), None);
        assert_eq!(parse_zip_version("manifest.json"), None);
    }

    #[test]
    fn validates_safe_zip_filenames() {
        assert!(is_safe_zip_filename("campus_map_v1.zip"));
        assert!(is_safe_zip_filename("nitw.zip"));
        assert!(!is_safe_zip_filename("../evil_v1.zip"));
        assert!(!is_safe_zip_filename("sub/map_v1.zip"));
        assert!(!is_safe_zip_filename("sub\\map_v1.zip"));
        assert!(!is_safe_zip_filename("map.json"));
    }

    #[test]
    fn parses_byte_ranges_including_unsatisfiable_416() {
        assert_eq!(
            parse_byte_range("bytes=0-499", 1000),
            RangeParseResult::Satisfiable { start: 0, end: 499 }
        );
        assert_eq!(
            parse_byte_range("bytes=500-", 1000),
            RangeParseResult::Satisfiable {
                start: 500,
                end: 999
            }
        );
        assert_eq!(
            parse_byte_range("bytes=800-5000", 1000),
            RangeParseResult::Satisfiable {
                start: 800,
                end: 999
            }
        );
        assert_eq!(
            parse_byte_range("bytes=-200", 1000),
            RangeParseResult::Satisfiable {
                start: 800,
                end: 999
            }
        );
        assert_eq!(
            parse_byte_range("bytes=1000-", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_byte_range("bytes=1500-2000", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_byte_range("bytes=-0", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_byte_range("bytes=0-", 0),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_byte_range("bytes=500-100", 1000),
            RangeParseResult::Ignore
        );
        assert_eq!(
            parse_byte_range("bytes=0-10, 20-30", 1000),
            RangeParseResult::Ignore
        );
        assert_eq!(parse_byte_range("items=0-5", 1000), RangeParseResult::Ignore);
    }

    #[tokio::test]
    async fn manifest_returns_not_found_when_folder_is_empty() {
        let dir = TempDir::new("trashly_maps_empty");
        let err = resolve_latest_manifest(&dir.path)
            .await
            .expect_err("expected 404 for empty maps dir");
        assert!(matches!(err, AppError::NotFound(_)));
    }

    #[tokio::test]
    async fn manifest_picks_latest_zip_and_does_not_leak_stale_checksums() {
        let dir = TempDir::new("trashly_maps_manifest");
        let v1_bytes = b"PK\x03\x04fake-zip-v1-payload";
        let v2_bytes = b"PK\x03\x04fake-zip-v2-longer-payload";
        std::fs::write(dir.path.join("campus_map_v1.zip"), v1_bytes).unwrap();
        std::fs::write(
            dir.path.join("manifest.json"),
            r#"{
                "bundle_id": "nitw_campus_map",
                "version": 1,
                "campus_name": "NIT Warangal",
                "file_checksums": { "campus.pmtiles": "abc123" }
            }"#,
        )
        .unwrap();

        let m1 = resolve_latest_manifest(&dir.path).await.unwrap();
        assert_eq!(m1.version, 1);
        assert_eq!(m1.download_url, "/campus/map/bundle?version=1");
        assert!(m1.requires_auth);
        assert_eq!(m1.size_bytes, v1_bytes.len() as u64);
        assert_eq!(m1.sha256, hex::encode(Sha256::digest(v1_bytes)));
        assert_eq!(
            m1.file_checksums.get("campus.pmtiles").map(String::as_str),
            Some("abc123")
        );

        // Drop a newer zip without touching manifest.json.
        std::fs::write(dir.path.join("campus_map_v2.zip"), v2_bytes).unwrap();
        let m2 = resolve_latest_manifest(&dir.path).await.unwrap();
        assert_eq!(m2.version, 2);
        assert_eq!(m2.download_url, "/campus/map/bundle?version=2");
        assert!(m2.requires_auth);
        assert_eq!(m2.size_bytes, v2_bytes.len() as u64);
        assert_eq!(m2.sha256, hex::encode(Sha256::digest(v2_bytes)));
        assert!(m2.file_checksums.is_empty());
    }

    #[tokio::test]
    async fn bundle_response_supports_full_206_resume_and_416_complete() {
        let dir = TempDir::new("trashly_maps_bundle");
        let payload = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let zip_path = dir.path.join("campus_map_v1.zip");
        std::fs::write(&zip_path, payload).unwrap();

        let bundle = DiscoveredZipBundle {
            version: 1,
            filename: "campus_map_v1.zip".to_string(),
            path: zip_path,
        };

        // 200 OK full download
        let resp = build_zip_bundle_response(&bundle, None).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/zip"
        );
        assert_eq!(
            resp.headers().get(header::ACCEPT_RANGES).unwrap(),
            "bytes"
        );
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            &payload.len().to_string()
        );
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], payload);

        // 206 Partial Content resume from byte 10
        let resp = build_zip_bundle_response(&bundle, Some("bytes=10-"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers().get(header::CONTENT_RANGE).unwrap(),
            &format!("bytes 10-{}/{}", payload.len() - 1, payload.len())
        );
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            &(payload.len() - 10).to_string()
        );
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], &payload[10..]);

        // 416 Range Not Satisfiable when already complete
        let already_done = format!("bytes={}-", payload.len());
        let resp = build_zip_bundle_response(&bundle, Some(&already_done))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            resp.headers().get(header::CONTENT_RANGE).unwrap(),
            &format!("bytes */{}", payload.len())
        );
    }

    #[tokio::test]
    async fn repo_maps_manifest_matches_campus_map_v1_zip() {
        let maps_dir = Path::new("./maps");
        let manifest_path = maps_dir.join(MANIFEST_FILENAME);
        let zip_path = maps_dir.join("campus_map_v1.zip");
        if !manifest_path.exists() || !zip_path.exists() {
            return;
        }

        let expected: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&manifest_path).unwrap()).unwrap();
        let resolved = resolve_latest_manifest(maps_dir).await.unwrap();
        let actual = serde_json::to_value(&resolved).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(resolved.render_format, "geojson");
        assert_eq!(resolved.entry_file, "campus_layers.geojson");
    }
}
