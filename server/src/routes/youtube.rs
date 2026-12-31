//! Resolves YouTube videos to a directly playable URL.
//!
//! YouTube no longer serves a combined audio+video format to most clients, and
//! the adaptive URLs it does serve are only usable by whichever client fetched
//! them. `yt-dlp` is the only extractor that keeps up with both, so resolution
//! is delegated to it and the result is cached until the signed URLs expire.

use crate::state::AppState;
use crate::ytdlp;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Redirect, Response},
    routing::get,
};
use once_cell::sync::Lazy;
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tracing::warn;

/// Signed googlevideo URLs outlive this comfortably, so a cache hit is always
/// still playable; the bound exists to keep hovering over a poster from
/// spawning an extractor process per frame.
const CACHE_TTL: Duration = Duration::from_secs(30 * 60);

static CACHE: Lazy<dashmap::DashMap<String, (Instant, ResolvedStream)>> =
    Lazy::new(dashmap::DashMap::new);

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/{id}", get(youtube_handler))
        // BetterStremio extension: join the adaptive video-only + audio-only
        // tracks with ffmpeg into an HLS stream. WKWebView cannot play two
        // media elements in lockstep, and its AVFoundation media stack rejects
        // chunked (unknown-length) fragmented MP4 over HTTP — HLS is the one
        // native format that streams without a known Content-Length.
        // Playlist lives under /mux/ so its relative segment URIs resolve to
        // /{id}/mux/seg_*.ts (the segment route below).
        .route("/{id}/mux/index.m3u8", get(youtube_mux_playlist_handler))
        .route("/{id}/mux/{file}", get(youtube_mux_segment_handler))
}

const MUX_JOB_IDLE: Duration = Duration::from_secs(180);
const MUX_PLAYLIST_WAIT: Duration = Duration::from_secs(20);

struct MuxJob {
    dir: PathBuf,
    last_access: AtomicU64,
    child: StdMutex<Option<tokio::process::Child>>,
    error: Arc<StdMutex<Option<String>>>,
}

impl MuxJob {
    /// Some detail when ffmpeg has already exited (so the job is dead).
    fn failed(&self) -> Option<String> {
        let mut guard = self.child.lock().unwrap_or_else(|e| e.into_inner());
        let Some(child) = guard.as_mut() else {
            return None;
        };
        match child.try_wait() {
            // ffmpeg exiting cleanly means the whole HLS playlist and all
            // segments are written — a completed job, not a failed one. Keep
            // serving those files until the idle sweeper removes the job.
            Ok(Some(status)) if status.success() => None,
            Ok(Some(status)) => {
                let detail = self
                    .error
                    .lock()
                    .ok()
                    .and_then(|e| e.clone())
                    .unwrap_or_else(|| format!("ffmpeg exited with {status}"));
                Some(detail)
            }
            _ => None,
        }
    }

    fn touch(&self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        self.last_access.store(now, Ordering::Relaxed);
    }
}

impl Drop for MuxJob {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.child.lock()
            && let Some(mut child) = guard.take()
        {
            let _ = child.start_kill();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

static MUX_JOBS: Lazy<dashmap::DashMap<String, Arc<MuxJob>>> = Lazy::new(dashmap::DashMap::new);
static MUX_LOCK: Lazy<tokio::sync::Mutex<()>> = Lazy::new(|| tokio::sync::Mutex::new(()));

fn sweep_mux_jobs() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let stale: Vec<String> = MUX_JOBS
        .iter()
        .filter(|entry| {
            now.saturating_sub(entry.value().last_access.load(Ordering::Relaxed)) > MUX_JOB_IDLE.as_secs()
                || entry.value().failed().is_some()
        })
        .map(|entry| entry.key().clone())
        .collect();
    for key in stale {
        MUX_JOBS.remove(&key);
    }
}

async fn ensure_mux_job(state: &AppState, video_id: &str) -> Result<Arc<MuxJob>, ResolveError> {
    sweep_mux_jobs();
    if let Some(job) = MUX_JOBS.get(video_id) {
        if job.failed().is_none() {
            job.touch();
            return Ok(job.clone());
        }
        drop(job);
        MUX_JOBS.remove(video_id);
    }
    // Resolve outside the global lock so one slow yt-dlp run doesn't block
    // mux jobs for every other trailer.
    let tracks = resolve_adaptive(state, video_id).await?;
    let _guard = MUX_LOCK.lock().await;
    if let Some(job) = MUX_JOBS.get(video_id) {
        if job.failed().is_none() {
            job.touch();
            return Ok(job.clone());
        }
        drop(job);
        MUX_JOBS.remove(video_id);
    }

    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!("betterstremio-yt-mux-{video_id}-{nonce}"));
    std::fs::create_dir_all(&dir).map_err(|error| {
        warn!(%error, video_id, "could not create YouTube mux temp dir");
        ResolveError::Unavailable(format!("could not create mux temp dir: {error}"))
    })?;
    let playlist = dir.join("index.m3u8");
    let segment_pattern = dir.join("seg_%05d.ts");
    let segment_arg = segment_pattern.to_string_lossy().into_owned();
    let playlist_arg = playlist.to_string_lossy().into_owned();

    let mut child = match tokio::process::Command::new("ffmpeg")
        .args([
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            &tracks.video.url,
            "-i",
            &tracks.audio.url,
            "-map",
            "0:v:0",
            "-map",
            "1:a:0",
            "-c",
            "copy",
            "-f",
            "hls",
            "-hls_time",
            "2",
            "-hls_list_size",
            "0",
            "-hls_playlist_type",
            "event",
            "-hls_segment_filename",
            &segment_arg,
            &playlist_arg,
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            let _ = std::fs::remove_dir_all(&dir);
            warn!(%error, video_id, "could not spawn ffmpeg for YouTube mux");
            return Err(ResolveError::Unavailable(format!(
                "Failed to spawn ffmpeg: {error}"
            )));
        }
    };

    let error: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));
    if let Some(mut stderr) = child.stderr.take() {
        let video_id = video_id.to_owned();
        let error_slot = Arc::clone(&error);
        tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut buf = String::new();
            let _ = stderr.read_to_string(&mut buf).await;
            let detail = buf.trim();
            if !detail.is_empty() {
                warn!(video_id, detail, "ffmpeg YouTube mux failed");
                if let Ok(mut slot) = error_slot.lock() {
                    *slot = Some(detail.to_owned());
                }
            }
        });
    }

    let job = Arc::new(MuxJob {
        dir,
        last_access: AtomicU64::new(0),
        child: StdMutex::new(Some(child)),
        error,
    });
    job.touch();
    MUX_JOBS.insert(video_id.to_owned(), Arc::clone(&job));
    Ok(job)
}

pub async fn youtube_mux_playlist_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let video_id = id.strip_suffix(".m3u8").unwrap_or(&id);
    if !is_video_id(video_id) {
        return (StatusCode::BAD_REQUEST, "Invalid YouTube ID").into_response();
    }
    let job = match ensure_mux_job(&state, video_id).await {
        Ok(job) => job,
        Err(error) => return error.into_response(),
    };
    job.touch();
    let playlist = job.dir.join("index.m3u8");
    let deadline = Instant::now() + MUX_PLAYLIST_WAIT;
    loop {
        if let Some(detail) = job.failed() {
            warn!(video_id, detail = %detail, "YouTube mux job failed");
            remove_mux_job(video_id, &job);
            return (StatusCode::BAD_GATEWAY, format!("YouTube mux failed: {detail}"))
                .into_response();
        }
        if let Ok(text) = std::fs::read_to_string(&playlist)
            && text.contains("#EXTINF")
            && text.contains("seg_")
        {
            return Response::builder()
                .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::from(text))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
        if Instant::now() >= deadline {
            remove_mux_job(video_id, &job);
            return (StatusCode::GATEWAY_TIMEOUT, "YouTube mux did not start in time")
                .into_response();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn remove_mux_job(video_id: &str, job: &Arc<MuxJob>) {
    if let Some(entry) = MUX_JOBS.get(video_id)
        && Arc::ptr_eq(entry.value(), job)
    {
        drop(entry);
        MUX_JOBS.remove(video_id);
    }
}

pub async fn youtube_mux_segment_handler(
    Path((id, file)): Path<(String, String)>,
) -> Response {
    if !is_video_id(&id) {
        return (StatusCode::BAD_REQUEST, "Invalid YouTube ID").into_response();
    }
    let safe = file.starts_with("seg_")
        && file.ends_with(".ts")
        && file
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-');
    if !safe {
        return (StatusCode::BAD_REQUEST, "Invalid segment").into_response();
    }
    let Some(job) = MUX_JOBS.get(&id).map(|entry| entry.clone()) else {
        return (StatusCode::NOT_FOUND, "No active mux for this video").into_response();
    };
    job.touch();
    let path = job.dir.join(&file);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(detail) = job.failed() {
            remove_mux_job(&id, &job);
            return (StatusCode::BAD_GATEWAY, format!("YouTube mux failed: {detail}"))
                .into_response();
        }
        if let Ok(bytes) = tokio::fs::read(&path).await {
            return Response::builder()
                .header(header::CONTENT_TYPE, "video/mp2t")
                .header(header::CACHE_CONTROL, "no-store")
                .header(header::ACCEPT_RANGES, "bytes")
                .body(Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
        if Instant::now() >= deadline {
            return (StatusCode::NOT_FOUND, "Segment not found").into_response();
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub async fn youtube_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let (video_id, as_json) = match id.strip_suffix(".json") {
        Some(stripped) => (stripped.to_owned(), true),
        None => (id, false),
    };

    if !is_video_id(&video_id) {
        return (StatusCode::BAD_REQUEST, "Invalid YouTube ID").into_response();
    }

    let stream = match resolve(&state, &video_id).await {
        Ok(stream) => stream,
        Err(error) => return error.into_response(),
    };

    if as_json {
        Json(stream.to_json()).into_response()
    } else {
        Redirect::temporary(&stream.url).into_response()
    }
}

/// YouTube IDs are 11 URL-safe base64 characters. Validating up front keeps
/// anything caller-controlled out of the extractor's argument list.
fn is_video_id(id: &str) -> bool {
    id.len() == 11
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

async fn resolve(state: &AppState, video_id: &str) -> Result<ResolvedStream, ResolveError> {
    if let Some(entry) = CACHE.get(video_id)
        && entry.0.elapsed() < CACHE_TTL
    {
        return Ok(entry.1.clone());
    }

    // Resolve formats without `--format`: yt-dlp versions differ in how they
    // honour a format selector (older copies reject the progressive selector
    // that newer YouTube clients require), while `--dump-single-json` returns
    // the complete formats list consistently — the same invocation the mux
    // route already relies on. Select the progressive track in Rust.
    let formats = probe_formats(state, video_id).await?;
    // Only report a directly playable progressive format here. When none is
    // offered the client falls back to the adaptive mux HLS route and waits
    // until that playlist is actually ready before mounting a video.
    let stream = select_progressive(&formats).ok_or(ResolveError::NoFormat)?;
    CACHE.insert(video_id.to_owned(), (Instant::now(), stream.clone()));
    Ok(stream)
}

/// Run the shared no-`--format` yt-dlp probe and return the full formats list.
async fn probe_formats(state: &AppState, video_id: &str) -> Result<Vec<YtFormat>, ResolveError> {
    let binary = ytdlp::resolve(&state.config_dir).await.map_err(|error| {
        warn!(%error, "yt-dlp is unavailable");
        ResolveError::Unavailable(error.to_string())
    })?;
    let deno = crate::deno_runtime::resolve(&state.config_dir)
        .await
        .map_err(|error| {
            warn!(%error, "deno is unavailable");
            ResolveError::Unavailable(error.to_string())
        })?;

    let output = ytdlp::command(&binary)
        .args([
            "--js-runtimes",
            &format!("deno:{}", deno.display()),
            "--quiet",
            "--no-warnings",
            "--no-playlist",
            "--dump-single-json",
            &format!("https://www.youtube.com/watch?v={video_id}"),
        ])
        .output()
        .await
        .map_err(|error| {
            warn!(%error, path = %binary.display(), "could not run yt-dlp");
            ResolveError::Unavailable(format!("could not run yt-dlp: {error}"))
        })?;

    if !output.status.success() {
        let detail = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        warn!(video_id, detail, "yt-dlp could not resolve the video");
        return Err(ResolveError::Extraction(detail));
    }

    let info: YtDlpFullInfo = serde_json::from_slice(&output.stdout).map_err(|error| {
        warn!(%error, video_id, "could not parse yt-dlp output");
        ResolveError::Extraction(format!("could not parse yt-dlp output: {error}"))
    })?;
    Ok(info.formats.unwrap_or_default())
}

/// Pick the best muxed progressive MP4 (H.264 + AAC) from the formats list.
fn select_progressive(formats: &[YtFormat]) -> Option<ResolvedStream> {
    let best = formats
        .iter()
        .filter(|f| f.url.is_some())
        .filter(|f| is_present(f.vcodec.as_deref()) && is_present(f.acodec.as_deref()))
        .filter(|f| {
            f.vcodec.as_deref().is_some_and(|v| v.starts_with("avc1"))
                && f.acodec.as_deref().is_some_and(|a| a.starts_with("mp4a"))
        })
        .filter(|f| f.ext.as_deref() == Some("mp4"))
        .max_by_key(|f| (f.height.unwrap_or(0), f.tbr.unwrap_or(0.0) as u64))?;
    ResolvedStream::from_format(best)
}

// ── BetterStremio extension: adaptive track resolution for server-side mux ──

static ADAPTIVE_CACHE: Lazy<dashmap::DashMap<String, (Instant, AdaptiveTracks)>> =
    Lazy::new(dashmap::DashMap::new);

#[derive(Clone)]
struct AdaptiveTracks {
    video: AdaptiveTrack,
    audio: AdaptiveTrack,
}

#[derive(Clone)]
struct AdaptiveTrack {
    url: String,
}

async fn resolve_adaptive(state: &AppState, video_id: &str) -> Result<AdaptiveTracks, ResolveError> {
    if let Some(entry) = ADAPTIVE_CACHE.get(video_id)
        && entry.0.elapsed() < CACHE_TTL
    {
        return Ok(entry.1.clone());
    }

    let formats = probe_formats(state, video_id).await?;
    let video = formats
        .iter()
        .filter(|f| f.url.is_some())
        .filter(|f| is_present(f.vcodec.as_deref()) && !is_present(f.acodec.as_deref()))
        .filter(|f| f.vcodec.as_deref().is_some_and(|v| v.starts_with("avc1")))
        .filter(|f| f.ext.as_deref() == Some("mp4"))
        .filter(|f| f.height.unwrap_or(0) <= 1080)
        .max_by_key(|f| (f.height.unwrap_or(0), f.tbr.unwrap_or(0.0) as u64))
        .ok_or_else(|| {
            warn!(video_id, "no H.264 adaptive video track is available");
            ResolveError::NoFormat
        })?;

    let audio = formats
        .iter()
        .filter(|f| f.url.is_some())
        .filter(|f| !is_present(f.vcodec.as_deref()) && is_present(f.acodec.as_deref()))
        .filter(|f| f.acodec.as_deref().is_some_and(|a| a.starts_with("mp4a")))
        .filter(|f| f.ext.as_deref() == Some("m4a"))
        .max_by(|a, b| {
            a.abr
                .unwrap_or(0.0)
                .partial_cmp(&b.abr.unwrap_or(0.0))
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .ok_or_else(|| {
            warn!(video_id, "no AAC adaptive audio track is available");
            ResolveError::NoFormat
        })?;

    let tracks = AdaptiveTracks {
        video: AdaptiveTrack {
            url: video.url.clone().unwrap_or_default(),
        },
        audio: AdaptiveTrack {
            url: audio.url.clone().unwrap_or_default(),
        },
    };
    ADAPTIVE_CACHE.insert(video_id.to_owned(), (Instant::now(), tracks.clone()));
    Ok(tracks)
}

#[derive(Deserialize)]
struct YtDlpFullInfo {
    formats: Option<Vec<YtFormat>>,
}

#[derive(Clone, Deserialize)]
struct YtFormat {
    url: Option<String>,
    format_id: Option<String>,
    ext: Option<String>,
    height: Option<u32>,
    format_note: Option<String>,
    vcodec: Option<String>,
    acodec: Option<String>,
    tbr: Option<f64>,
    abr: Option<f64>,
    duration: Option<f64>,
    protocol: Option<String>,
    is_live: Option<bool>,
}

enum ResolveError {
    /// The extractor itself could not be obtained or started.
    Unavailable(String),
    /// The extractor ran but could not produce stream information.
    Extraction(String),
    /// The video has no format carrying both audio and video.
    NoFormat,
}

impl IntoResponse for ResolveError {
    fn into_response(self) -> axum::response::Response {
        match self {
            Self::Unavailable(detail) => (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("YouTube support is unavailable: {detail}"),
            ),
            Self::Extraction(detail) => (
                StatusCode::BAD_GATEWAY,
                format!("Failed to get video info: {detail}"),
            ),
            Self::NoFormat => (
                StatusCode::NOT_FOUND,
                "No suitable video format found".to_owned(),
            ),
        }
        .into_response()
    }
}

/// The subset of `yt-dlp --dump-single-json` this route depends on. With a
/// single-file `--format`, the selected format is flattened onto the top level.
#[derive(Deserialize)]
struct YtDlpInfo {
    url: Option<String>,
    format_id: Option<String>,
    ext: Option<String>,
    height: Option<u32>,
    format_note: Option<String>,
    vcodec: Option<String>,
    acodec: Option<String>,
    duration: Option<f64>,
    protocol: Option<String>,
    is_live: Option<bool>,
}

#[derive(Clone)]
struct ResolvedStream {
    url: String,
    itag: Option<u64>,
    quality: String,
    container: String,
    mime_type: String,
    has_video: bool,
    has_audio: bool,
    is_live: bool,
    is_hls: bool,
    is_dash: bool,
    duration_ms: Option<u64>,
}

impl ResolvedStream {
    fn from_format(f: &YtFormat) -> Option<Self> {
        let url = f.url.clone()?;
        let has_video = is_present(f.vcodec.as_deref());
        let has_audio = is_present(f.acodec.as_deref());
        if !has_video || !has_audio {
            return None;
        }
        let container = f.ext.clone().unwrap_or_else(|| "mp4".to_owned());
        let protocol = f.protocol.clone().unwrap_or_default();
        Some(Self {
            url,
            itag: f.format_id.as_deref().and_then(|id| id.parse().ok()),
            quality: f
                .format_note
                .clone()
                .filter(|note| !note.is_empty())
                .or_else(|| f.height.map(|height| format!("{height}p")))
                .unwrap_or_else(|| "unknown".to_owned()),
            mime_type: mime_type(&container, f.vcodec.as_deref(), f.acodec.as_deref()),
            container,
            has_video,
            has_audio,
            is_live: f.is_live.unwrap_or(false),
            is_hls: protocol.contains("m3u8"),
            is_dash: protocol.contains("dash"),
            duration_ms: f.duration.map(|seconds| (seconds * 1000.0) as u64),
        })
    }

    fn from_info(info: YtDlpInfo) -> Option<Self> {
        let url = info.url?;
        let has_video = is_present(info.vcodec.as_deref());
        let has_audio = is_present(info.acodec.as_deref());
        if !has_video || !has_audio {
            return None;
        }

        let container = info.ext.unwrap_or_else(|| "mp4".to_owned());
        let protocol = info.protocol.unwrap_or_default();

        Some(Self {
            url,
            itag: info.format_id.as_deref().and_then(|id| id.parse().ok()),
            quality: info
                .format_note
                .filter(|note| !note.is_empty())
                .or_else(|| info.height.map(|height| format!("{height}p")))
                .unwrap_or_else(|| "unknown".to_owned()),
            mime_type: mime_type(&container, info.vcodec.as_deref(), info.acodec.as_deref()),
            container,
            has_video,
            has_audio,
            is_live: info.is_live.unwrap_or(false),
            is_hls: protocol.contains("m3u8"),
            is_dash: protocol.contains("dash"),
            duration_ms: info.duration.map(|seconds| (seconds * 1000.0) as u64),
        })
    }

    /// Mirrors the response shape the previous implementation returned, so
    /// existing `/yt/<id>.json` callers keep working.
    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "url": self.url,
            "itag": self.itag,
            "quality": self.quality,
            "container": self.container,
            "hasVideo": self.has_video,
            "hasAudio": self.has_audio,
            "isLive": self.is_live,
            "isHLS": self.is_hls,
            "isDashMPD": self.is_dash,
            "approxDurationMs": self.duration_ms.map(|ms| ms.to_string()),
            "mimeType": self.mime_type,
        })
    }
}

/// yt-dlp reports a missing track as the literal string `none`.
fn is_present(codec: Option<&str>) -> bool {
    codec.is_some_and(|codec| !codec.is_empty() && codec != "none")
}

fn mime_type(container: &str, vcodec: Option<&str>, acodec: Option<&str>) -> String {
    let base = match container {
        "webm" => "video/webm",
        "3gp" => "video/3gpp",
        _ => "video/mp4",
    };

    let codecs = [vcodec, acodec]
        .into_iter()
        .filter(|codec| is_present(*codec))
        .map(|codec| codec.unwrap_or_default())
        .collect::<Vec<_>>()
        .join(", ");

    if codecs.is_empty() {
        base.to_owned()
    } else {
        format!("{base}; codecs=\"{codecs}\"")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn video_ids_are_validated() {
        assert!(is_video_id("P3uI5sLosKU"));
        assert!(is_video_id("rt-2cxAiPJ_"));
        assert!(!is_video_id("short"));
        assert!(!is_video_id("P3uI5sLosKU_toolong"));
        assert!(!is_video_id("--help; rm -"));
    }

    #[test]
    fn a_progressive_format_resolves() {
        let stream = ResolvedStream::from_info(YtDlpInfo {
            url: Some("https://example.com/video.mp4".to_owned()),
            format_id: Some("18".to_owned()),
            ext: Some("mp4".to_owned()),
            height: Some(360),
            format_note: None,
            vcodec: Some("avc1.42001E".to_owned()),
            acodec: Some("mp4a.40.2".to_owned()),
            duration: Some(157.0),
            protocol: Some("https".to_owned()),
            is_live: Some(false),
        })
        .expect("a progressive format should resolve");

        assert_eq!(stream.itag, Some(18));
        assert_eq!(stream.quality, "360p");
        assert_eq!(stream.duration_ms, Some(157_000));
        assert_eq!(
            stream.mime_type,
            "video/mp4; codecs=\"avc1.42001E, mp4a.40.2\""
        );
        assert!(!stream.is_hls && !stream.is_dash);
    }

    #[test]
    fn a_video_only_format_is_rejected() {
        // Handing an adaptive stream back would give the caller silent video.
        let stream = ResolvedStream::from_info(YtDlpInfo {
            url: Some("https://example.com/video.mp4".to_owned()),
            format_id: Some("137".to_owned()),
            ext: Some("mp4".to_owned()),
            height: Some(1080),
            format_note: None,
            vcodec: Some("avc1.640028".to_owned()),
            acodec: Some("none".to_owned()),
            duration: Some(157.0),
            protocol: Some("https".to_owned()),
            is_live: Some(false),
        });

        assert!(stream.is_none());
    }
}
