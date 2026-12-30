//! BetterStremio extension: stream-server disk cache inspection + management.
//!
//! `/stats.json` only reports live engines. On a long-running remote server,
//! files can remain on disk after their engine was removed (or after a restart
//! failed to restore them). These routes scan the download folder itself so
//! the app can show every cached file and delete it, plus stream individual
//! cached files (with HTTP Range) so the user can explicitly pull a remote
//! cache entry to their local machine via the mirror worker.

use crate::state::AppState;
use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use walkdir::WalkDir;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/cache.json", get(list_cache))
        .route("/cache/remove", get(remove_cache).post(remove_cache))
        .route("/cache/file", get(serve_cache_file))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CacheFile {
    /// Path relative to the cache root (includes the top-level entry name).
    path: String,
    /// Path relative to the entry itself.
    relative_path: String,
    length: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CacheEntry {
    name: String,
    /// Top-level entry name relative to the cache root.
    path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    info_hash: Option<String>,
    live: bool,
    size: u64,
    file_count: usize,
    files: Vec<CacheFile>,
    modified: u64,
}

fn is_skipped(name: &str) -> bool {
    name.is_empty()
        || name.starts_with('.')
        || name == "session.json"
        || name.ends_with(".torrent")
        || name.ends_with(".bitv")
}

/// Read `session.json` to map absolute output folders back to info hashes.
async fn session_folder_map(root: &Path) -> HashMap<PathBuf, String> {
    let mut map = HashMap::new();
    let Ok(raw) = tokio::fs::read_to_string(root.join("session.json")).await else {
        return map;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return map;
    };
    let Some(torrents) = value.get("torrents").and_then(|v| v.as_object()) else {
        return map;
    };
    for item in torrents.values() {
        let Some(ih) = item.get("info_hash").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(folder) = item.get("output_folder").and_then(|v| v.as_str()) else {
            continue;
        };
        map.insert(PathBuf::from(folder), ih.to_lowercase());
    }
    map
}

fn mtime_ms(meta: &std::fs::Metadata) -> u64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub async fn list_cache(State(state): State<AppState>) -> impl IntoResponse {
    let root = state.stream_engine().download_dir.clone();
    let live: HashSet<String> = state
        .stream_engine()
        .list_engines()
        .await
        .into_iter()
        .map(|h| h.to_lowercase())
        .collect();
    let folders = session_folder_map(&root).await;

    let mut entries: Vec<CacheEntry> = Vec::new();
    if let Ok(mut dir) = tokio::fs::read_dir(&root).await {
        while let Ok(Some(entry)) = dir.next_entry().await {
            let name = entry.file_name().to_string_lossy().to_string();
            if is_skipped(&name) {
                continue;
            }
            let path = entry.path();
            let Ok(meta) = tokio::fs::metadata(&path).await else {
                continue;
            };
            if meta.is_file() && meta.len() == 0 {
                continue;
            }
            let path_display = name.clone();
            let mut files = Vec::new();
            let mut size = 0u64;
            let mut modified = mtime_ms(&meta);
            if meta.is_dir() {
                for walk in WalkDir::new(&path).into_iter().filter_map(|e| e.ok()) {
                    if !walk.file_type().is_file() {
                        continue;
                    }
                    let Ok(fmeta) = walk.metadata() else { continue };
                    let full = walk.path();
                    let Ok(rel_root) = full.strip_prefix(&root) else { continue };
                    let rel_entry = full.strip_prefix(&path).unwrap_or(full);
                    let length = fmeta.len();
                    size += length;
                    modified = modified.max(mtime_ms(&fmeta));
                    files.push(CacheFile {
                        path: rel_root.to_string_lossy().replace('\\', "/"),
                        relative_path: rel_entry.to_string_lossy().replace('\\', "/"),
                        length,
                    });
                }
            } else {
                size = meta.len();
                files.push(CacheFile {
                    path: path_display.clone(),
                    relative_path: name.clone(),
                    length: meta.len(),
                });
            }
            if files.is_empty() {
                continue;
            }
            files.sort_by(|a, b| a.path.cmp(&b.path));
            let info_hash = folders.get(&path).cloned().or_else(|| {
                // Also try canonical paths in case the folder was moved/renamed.
                let canon = std::fs::canonicalize(&path).ok()?;
                folders
                    .iter()
                    .find(|(k, _)| std::fs::canonicalize(k).map(|c| c == canon).unwrap_or(false))
                    .map(|(_, v)| v.clone())
            });
            let live_flag = info_hash
                .as_ref()
                .map(|h| live.contains(h))
                .unwrap_or(false);
            entries.push(CacheEntry {
                name,
                path: path_display,
                info_hash,
                live: live_flag,
                size,
                file_count: files.len(),
                files,
                modified,
            });
        }
    }
    entries.sort_by(|a, b| b.modified.cmp(&a.modified).then_with(|| a.name.cmp(&b.name)));
    Json(serde_json::json!({
        "root": root.to_string_lossy(),
        "entries": entries,
    }))
}

fn valid_top_name(name: &str) -> bool {
    if is_skipped(name) {
        return false;
    }
    let mut comps = Path::new(name).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => true,
        _ => false,
    }
}

#[derive(Deserialize)]
pub struct RemoveCacheQuery {
    pub path: String,
    #[serde(rename = "infoHash")]
    pub info_hash: Option<String>,
}

pub async fn remove_cache(
    State(state): State<AppState>,
    Query(q): Query<RemoveCacheQuery>,
) -> Response {
    if !valid_top_name(&q.path) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "invalid cache path" })),
        )
            .into_response();
    }
    let engine = state.stream_engine();
    let root = engine.download_dir.clone();
    let mut removed_engine = false;
    if let Some(ih) = q.info_hash.as_deref().map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty()) {
        // Only remove when the engine is actually live; remove_engine_with_files
        // on an unknown hash is harmless but don't log a removal.
        if engine.get_engine(&ih).await.is_some() {
            engine.remove_engine_with_files(&ih, true).await;
            removed_engine = true;
        }
        // Orphaned session metadata for this hash.
        let torrent_meta = root.join(format!("{ih}.torrent"));
        let _ = tokio::fs::remove_file(torrent_meta).await;
    }
    let target = root.join(&q.path);
    let mut removed_files = false;
    if target.exists() {
        let result = if target.is_dir() {
            tokio::fs::remove_dir_all(&target).await
        } else {
            tokio::fs::remove_file(&target).await
        };
        if let Err(e) = result {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": format!("could not delete cache files: {e}") })),
            )
                .into_response();
        }
        removed_files = true;
    }
    Json(serde_json::json!({
        "ok": true,
        "removedEngine": removed_engine,
        "removedFiles": removed_files,
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct CacheFileQuery {
    pub path: String,
}

fn parse_range(value: &str, size: u64) -> Option<(u64, u64)> {
    let rest = value.strip_prefix("bytes=")?;
    let first = rest.split(',').next()?;
    let (start_s, end_s) = first.split_once('-')?;
    if size == 0 {
        return None;
    }
    if start_s.is_empty() {
        let suffix: u64 = end_s.trim().parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = size.saturating_sub(suffix);
        return Some((start, size - 1));
    }
    let start: u64 = start_s.trim().parse().ok()?;
    if start >= size {
        return None;
    }
    let end = if end_s.trim().is_empty() {
        size - 1
    } else {
        end_s.trim().parse::<u64>().ok()?.min(size - 1)
    };
    if end < start {
        return None;
    }
    Some((start, end))
}

pub async fn serve_cache_file(
    State(state): State<AppState>,
    Query(q): Query<CacheFileQuery>,
    headers: HeaderMap,
) -> Response {
    let root = state.stream_engine().download_dir.clone();
    let rel = Path::new(&q.path);
    if rel.is_absolute()
        || rel
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return (StatusCode::BAD_REQUEST, "Invalid path").into_response();
    }
    let target = root.join(rel);
    let Ok(meta) = tokio::fs::metadata(&target).await else {
        return (StatusCode::NOT_FOUND, "File not found").into_response();
    };
    if !meta.is_file() {
        return (StatusCode::NOT_FOUND, "File not found").into_response();
    }
    let size = meta.len();
    let (start, end, partial) = if let Some(range) = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
    {
        match parse_range(range, size) {
            Some((s, e)) => (s, e, true),
            None => {
                return (
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    [(header::CONTENT_RANGE, format!("bytes */{size}"))],
                    "Range Not Satisfiable",
                )
                    .into_response();
            }
        }
    } else {
        (0, size.saturating_sub(1), false)
    };
    let length = if size == 0 { 0 } else { end - start + 1 };
    let mut file = match File::open(&target).await {
        Ok(f) => f,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("open failed: {e}")).into_response();
        }
    };
    if size > 0
        && let Err(e) = file.seek(std::io::SeekFrom::Start(start)).await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("seek failed: {e}")).into_response();
    }
    let stream = ReaderStream::new(file.take(length));
    let mut res_headers = HeaderMap::new();
    res_headers.insert(header::CONTENT_TYPE, "application/octet-stream".parse().unwrap());
    res_headers.insert(header::CONTENT_LENGTH, length.into());
    res_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    if partial {
        res_headers.insert(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{size}").parse().unwrap(),
        );
    }
    let status = if partial { StatusCode::PARTIAL_CONTENT } else { StatusCode::OK };
    (status, res_headers, Body::from_stream(stream)).into_response()
}
