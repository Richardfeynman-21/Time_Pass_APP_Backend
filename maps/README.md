# Campus Map Bundles

Place versioned campus map `.zip` archives in this directory (configured via `CAMPUS_MAPS_DIR`, default `./maps`).

## Naming convention

- `campus_map_v1.zip`
- `campus_map_v2.zip`
- Any filename matching `*_v<N>.zip` where `N >= 1` is automatically discovered.

The backend automatically selects the highest versioned `.zip`, computes its `size_bytes` and `sha256` (cached by file size and mtime), and serves it via:

- `GET /api/v1/campus/map/manifest` (JWT Bearer required)
- `GET /api/v1/campus/map/bundle?version=<version>` (JWT Bearer required; supports `Accept-Ranges: bytes`, `206 Partial Content`, and `416 Range Not Satisfiable`)

## Optional `manifest.json` metadata

`manifest.json` holds metadata such as `bundle_id`, `campus_name`, `render_format`, `entry_file`, `style_file`, `min_app_version`, `bounds`, and `center`.

Optional version-specific fields (only applied when `version` matches the served `.zip`):

- `file_checksums`: map of archive entry filenames to SHA-256 hex strings
- `updated_at`: explicit RFC 3339 UTC timestamp (defaults to file mtime)
- `bundle_file`: custom `.zip` filename inside this directory (no subdirectories)
- `download_url` / `requires_auth`: override to serve from Cloudflare R2 / S3 / CDN instead of local disk (when no local `.zip` is present, `GET /api/v1/campus/map/bundle` issues a `302 Found` redirect to the external URL)
