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
use std::sync::OnceLock;
use tokio::sync::Mutex as AsyncMutex;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use walkdir::WalkDir;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/cache.json", get(list_cache))
        .route("/cache/remove", get(remove_cache).post(remove_cache))
        .route("/cache/file", get(serve_cache_file))
        .route("/cache/pin", get(set_pin).post(pin_post))
        .route("/cache/clear", get(clear_cache).post(clear_cache))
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
    pinned: bool,
    size: u64,
    file_count: usize,
    files: Vec<CacheFile>,
    modified: u64,
}

/// A server-side pin. Pins are intentionally independent of the frontend's
/// download queue: a pin references a cache entry by path, info hash or
/// normalized torrent/file name. Pinned entries are never auto-trimmed or
/// removed by "clear cache".
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(rename_all = "camelCase")]
pub struct CachePin {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Serialize, Deserialize, Default)]
struct PinFile {
    #[serde(default)]
    pins: Vec<CachePin>,
}

const PINS_FILE: &str = "cache-pins.json";

fn pins_lock() -> &'static AsyncMutex<()> {
    static LOCK: OnceLock<AsyncMutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| AsyncMutex::new(()))
}

fn normalize_name(name: &str) -> String {
    name.trim().trim_end_matches(['/', '\\']).to_lowercase()
}

async fn load_pins(root: &Path) -> Vec<CachePin> {
    let Ok(raw) = tokio::fs::read_to_string(root.join(PINS_FILE)).await else {
        return Vec::new();
    };
    serde_json::from_str::<PinFile>(&raw)
        .map(|p| p.pins)
        .unwrap_or_default()
}

async fn save_pins(root: &Path, pins: &[CachePin]) -> anyhow::Result<()> {
    tokio::fs::create_dir_all(root).await?;
    let body = serde_json::to_string_pretty(&PinFile { pins: pins.to_vec() })?;
    tokio::fs::write(root.join(PINS_FILE), body).await?;
    Ok(())
}

fn entry_matches_pin(entry_path: &str, entry_name: &str, info_hash: Option<&str>, pin: &CachePin) -> bool {
    if let Some(p) = &pin.path
        && p == entry_path
    {
        return true;
    }
    if let Some(h) = &pin.info_hash
        && info_hash.map(|v| v.eq_ignore_ascii_case(h.trim())).unwrap_or(false)
    {
        return true;
    }
    if let Some(n) = &pin.name
        && normalize_name(n) == normalize_name(entry_name)
    {
        return true;
    }
    false
}

fn is_pinned(entry: &CacheEntry, pins: &[CachePin]) -> bool {
    pins.iter()
        .any(|p| entry_matches_pin(&entry.path, &entry.name, entry.info_hash.as_deref(), p))
}

/// Add a pin for a download created via `/create { download: true }`.
pub async fn pin_download(state: &AppState, info_hash: &str, name: &str) {
    let root = state.stream_engine().download_dir.clone();
    let _guard = pins_lock().lock().await;
    let mut pins = load_pins(&root).await;
    let ih = info_hash.trim().to_lowercase();
    if pins.iter().any(|p| p.info_hash.as_deref() == Some(ih.as_str()) || p.name.as_deref().map(normalize_name) == Some(normalize_name(name))) {
        return;
    }
    pins.push(CachePin {
        path: None,
        info_hash: (!ih.is_empty()).then_some(ih),
        name: (!name.trim().is_empty()).then(|| name.trim().to_string()),
    });
    let _ = save_pins(&root, &pins).await;
}

/// BetterStremio extension: restored pins mark live engines as Downloads so
/// idle cleanup does not pause/remove unfinished jobs after a server restart.
pub async fn restore_download_modes(state: &AppState) {
    let root = state.stream_engine().download_dir.clone();
    let pins = load_pins(&root).await;
    if pins.is_empty() {
        return;
    }
    let stats = state.stream_engine().get_all_statistics().await;
    for s in stats.values() {
        let pinned = pins.iter().any(|p| {
            p.info_hash
                .as_deref()
                .is_some_and(|h| h.eq_ignore_ascii_case(&s.info_hash))
                || p.name
                    .as_deref()
                    .is_some_and(|n| normalize_name(n) == normalize_name(&s.name))
        });
        if pinned {
            state.stream_engine().mark_download_mode(&s.info_hash).await;
        }
    }
}

pub async fn remove_pin_for_hash(state: &AppState, info_hash: &str) {
    let root = state.stream_engine().download_dir.clone();
    let ih = info_hash.trim().to_lowercase();
    if ih.is_empty() {
        return;
    }
    let _guard = pins_lock().lock().await;
    let mut pins = load_pins(&root).await;
    let before = pins.len();
    pins.retain(|p| p.info_hash.as_deref() != Some(ih.as_str()));
    if pins.len() != before {
        let _ = save_pins(&root, &pins).await;
    }
}

async fn scan_cache_entries(state: &AppState) -> (PathBuf, Vec<CacheEntry>) {
    let root = state.stream_engine().download_dir.clone();
    let live_stats = state.stream_engine().get_all_statistics().await;
    let live: HashSet<String> = live_stats.keys().map(|h| h.to_lowercase()).collect();
    let mut live_names: HashSet<String> = HashSet::new();
    for stats in live_stats.values() {
        if !stats.name.trim().is_empty() {
            live_names.insert(normalize_name(&stats.name));
        }
        for f in &stats.files {
            if !f.name.trim().is_empty() {
                live_names.insert(normalize_name(&f.name));
            }
            if !f.path.trim().is_empty() {
                if let Some(top) = f.path.replace('\\', "/").split('/').next() {
                    live_names.insert(normalize_name(top));
                }
            }
        }
    }
    let folders = session_folder_map(&root).await;
    let pins = load_pins(&root).await;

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
                let canon = std::fs::canonicalize(&path).ok()?;
                folders
                    .iter()
                    .find(|(k, _)| std::fs::canonicalize(k).map(|c| c == canon).unwrap_or(false))
                    .map(|(_, v)| v.clone())
            });
            let live_flag = info_hash
                .as_ref()
                .map(|h| live.contains(h))
                .unwrap_or(false)
                || live_names.contains(&normalize_name(&name));
            let mut cache_entry = CacheEntry {
                name,
                path: path_display,
                info_hash,
                live: live_flag,
                pinned: false,
                size,
                file_count: files.len(),
                files,
                modified,
            };
            cache_entry.pinned = is_pinned(&cache_entry, &pins);
            entries.push(cache_entry);
        }
    }
    entries.sort_by(|a, b| b.modified.cmp(&a.modified).then_with(|| a.name.cmp(&b.name)));
    (root, entries)
}

pub async fn list_cache(State(state): State<AppState>) -> impl IntoResponse {
    let (root, entries) = scan_cache_entries(&state).await;
    Json(serde_json::json!({
        "root": root.to_string_lossy(),
        "entries": entries,
    }))
}

/// Delete one top-level cache entry's files and orphan sidecar metadata.
async fn delete_entry_files(root: &Path, entry: &CacheEntry) {
    let target = root.join(&entry.path);
    let _ = if target.is_dir() {
        tokio::fs::remove_dir_all(&target).await
    } else {
        tokio::fs::remove_file(&target).await
    };
    if let Some(ih) = &entry.info_hash {
        let _ = tokio::fs::remove_file(root.join(format!("{ih}.torrent"))).await;
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrimResult {
    pub limit: Option<u64>,
    pub total_before: u64,
    pub total_after: u64,
    pub removed: usize,
    pub freed_bytes: u64,
    pub skipped: &'static str,
}

/// Server-side cache budget: evicts unpinned, inactive cache entries oldest
/// first (by entry mtime) until the total of unpinned entries is within
/// `cacheSize`. Pinned entries are excluded from the budget and never removed.
pub async fn trim_cache(state: &AppState) -> TrimResult {
    let cache_size = state.settings.read().await.cache_size;
    let limit = match cache_size {
        None => {
            return TrimResult { limit: None, total_before: 0, total_after: 0, removed: 0, freed_bytes: 0, skipped: "unlimited" };
        }
        Some(v) if !v.is_finite() || v < 0.0 => {
            return TrimResult { limit: None, total_before: 0, total_after: 0, removed: 0, freed_bytes: 0, skipped: "unlimited" };
        }
        Some(v) => v as u64,
    };
    let (root, entries) = scan_cache_entries(state).await;
    // Pinned entries are outside the budget (downloads grow indefinitely).
    let total_before: u64 = entries.iter().filter(|e| !e.pinned).map(|e| e.size).sum();
    let mut total_after = total_before;
    if limit > 0 && total_before <= limit {
        return TrimResult { limit: Some(limit), total_before, total_after, removed: 0, freed_bytes: 0, skipped: "under_limit" };
    }
    let mut evictable: Vec<&CacheEntry> = entries.iter().filter(|e| !e.pinned && !e.live).collect();
    evictable.sort_by(|a, b| a.modified.cmp(&b.modified).then_with(|| a.name.cmp(&b.name)));
    let mut removed = 0usize;
    let mut freed = 0u64;
    for entry in evictable {
        if limit > 0 && total_after <= limit {
            break;
        }
        delete_entry_files(&root, entry).await;
        total_after = total_after.saturating_sub(entry.size);
        freed += entry.size;
        removed += 1;
        tracing::debug!(entry = %entry.path, size = entry.size, "cache trim evicted entry");
    }
    TrimResult { limit: Some(limit), total_before, total_after, removed, freed_bytes: freed, skipped: "trimmed" }
}


fn is_skipped(name: &str) -> bool {
    name.is_empty()
        || name.starts_with('.')
        || name == "session.json"
        || name == PINS_FILE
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
    // Forget pins for the deleted entry/hash.
    {
        let _guard = pins_lock().lock().await;
        let mut pins = load_pins(&root).await;
        let before = pins.len();
        let ih = q.info_hash.as_deref().map(|s| s.trim().to_lowercase());
        let q_path_norm = normalize_name(&q.path);
        pins.retain(|p| {
            let path_match = p.path.as_deref() == Some(q.path.as_str());
            let hash_match = match (p.info_hash.as_deref(), ih.as_deref()) {
                (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                _ => false,
            };
            let name_match = p
                .name
                .as_deref()
                .map(|n| {
                    let n_norm = normalize_name(n);
                    n_norm == q_path_norm || n_norm == q_path_norm.trim_end_matches(".torrent")
                })
                .unwrap_or(false);
            !(path_match || hash_match || name_match)
        });
        if pins.len() != before {
            let _ = save_pins(&root, &pins).await;
        }
    }
    Json(serde_json::json!({
        "ok": true,
        "removedEngine": removed_engine,
        "removedFiles": removed_files,
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct PinQuery {
    pub path: String,
    #[serde(rename = "infoHash")]
    pub info_hash: Option<String>,
    pub name: Option<String>,
    pub pinned: Option<bool>,
}

#[derive(Deserialize)]
pub struct PinBody {
    pub path: String,
    #[serde(rename = "infoHash")]
    pub info_hash: Option<String>,
    pub name: Option<String>,
    pub pinned: bool,
}

fn apply_pin(root: &str, path: &str, info_hash: Option<&str>, name: Option<&str>, pinned: bool) -> PinApplyResult {
    let root_path = PathBuf::from(root);
    // caller holds lock; sync file io is tiny
    let mut pins = std::fs::read_to_string(root_path.join(PINS_FILE))
        .ok()
        .and_then(|raw| serde_json::from_str::<PinFile>(&raw).ok())
        .map(|p| p.pins)
        .unwrap_or_default();
    if pinned {
        let entry_name = name.map(str::to_string).unwrap_or_else(|| path.to_string());
        if !pins.iter().any(|p| entry_matches_pin(path, &entry_name, info_hash, p)) {
            pins.push(CachePin {
                path: Some(path.to_string()),
                info_hash: info_hash.map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty()),
                name: name.map(str::to_string).filter(|s| !s.trim().is_empty()),
            });
        }
    } else {
        pins.retain(|p| {
            let path_match = p.path.as_deref() == Some(path);
            let hash_match = match (p.info_hash.as_deref(), info_hash) {
                (Some(a), Some(b)) => a.eq_ignore_ascii_case(b.trim()),
                _ => false,
            };
            let name_match = match (p.name.as_deref(), name) {
                (Some(a), Some(b)) => normalize_name(a) == normalize_name(b),
                _ => false,
            };
            !(path_match || hash_match || name_match)
        });
    }
    let _ = std::fs::create_dir_all(&root_path);
    if let Ok(body) = serde_json::to_string_pretty(&PinFile { pins: pins.clone() }) {
        let _ = std::fs::write(root_path.join(PINS_FILE), body);
    }
    PinApplyResult { pinned, pins }
}

struct PinApplyResult { pinned: bool, pins: Vec<CachePin> }

async fn set_pin_inner(state: &AppState, path: &str, info_hash: Option<&str>, name: Option<&str>, pinned: bool) -> Response {
    if !valid_top_name(path) {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": "invalid cache path" }))).into_response();
    }
    let root = state.stream_engine().download_dir.clone();
    let _guard = pins_lock().lock().await;
    let result = apply_pin(&root.to_string_lossy(), path, info_hash, name, pinned);
    Json(serde_json::json!({ "ok": true, "path": path, "pinned": result.pinned, "pins": result.pins.len() })).into_response()
}

pub async fn set_pin(State(state): State<AppState>, Query(q): Query<PinQuery>) -> Response {
    let pinned = q.pinned.unwrap_or(true);
    set_pin_inner(&state, &q.path, q.info_hash.as_deref(), q.name.as_deref(), pinned).await
}

pub async fn pin_post(State(state): State<AppState>, Json(body): Json<PinBody>) -> Response {
    set_pin_inner(&state, &body.path, body.info_hash.as_deref(), body.name.as_deref(), body.pinned).await
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClearResult {
    pub removed: usize,
    pub freed_bytes: u64,
}

/// Clear all unpinned, inactive cache entries; pinned/live entries are kept.
pub async fn clear_cache(State(state): State<AppState>) -> impl IntoResponse {
    let (root, entries) = scan_cache_entries(&state).await;
    let mut removed = 0usize;
    let mut freed = 0u64;
    for entry in entries.iter().filter(|e| !e.pinned && !e.live) {
        delete_entry_files(&root, entry).await;
        removed += 1;
        freed += entry.size;
    }
    Json(ClearResult { removed, freed_bytes: freed })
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
