//! MyStremio extension: direct local-file HLS playback.
//!
//! Downloaded files sometimes live outside the torrent engine (mirrored
//! copies, imports, or a cache directory that was recreated without session
//! metadata). Playing those through the normal `/hlsv2/{infoHash}/...`
//! pipeline re-creates a torrent engine from the infoHash, which either
//! stalls or fails. These additive routes transcode a validated path inside
//! the configured download/cache roots straight with ffmpeg instead.

use crate::state::AppState;
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use tokio_util::io::ReaderStream;
use enginefs::hls::{HlsEngine, ProbeResult, TranscodeConfig};
use serde::Deserialize;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Deserialize)]
pub struct LocalPathQuery {
    pub path: String,
}

#[derive(Deserialize)]
pub struct LocalHlsQuery {
    pub path: String,
    pub audio: Option<usize>,
    pub session: Option<String>,
}

type ProbeCache = HashMap<String, (u64, u64, Arc<ProbeResult>)>;

fn probe_cache() -> &'static Mutex<ProbeCache> {
    static CACHE: OnceLock<Mutex<ProbeCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

async fn allowed_roots(state: &AppState) -> Vec<PathBuf> {
    let cache_root = state.settings.read().await.cache_root.clone();
    let mut roots = vec![state.stream_engine().download_dir.clone()];
    if !cache_root.is_empty() {
        roots.push(PathBuf::from(cache_root));
    }
    roots
}

/// Canonicalize and require the file to live under the configured download
/// or cache root. This endpoint is additive and must never become an
/// arbitrary-file-read primitive if the server is bound to the LAN.
async fn resolve_media_path(state: &AppState, raw: &str) -> Result<PathBuf, Response> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "Missing path").into_response());
    }
    let canonical = std::fs::canonicalize(raw)
        .map_err(|_| (StatusCode::NOT_FOUND, "File not found").into_response())?;
    if !canonical.is_file() {
        return Err((StatusCode::BAD_REQUEST, "Not a file").into_response());
    }
    for root in allowed_roots(state).await {
        if let Ok(root) = std::fs::canonicalize(root)
            && canonical.starts_with(&root)
        {
            return Ok(canonical);
        }
    }
    Err((StatusCode::FORBIDDEN, "Path is outside the media directory").into_response())
}

async fn probe_path(path: &PathBuf) -> Result<Arc<ProbeResult>, Response> {
    let meta = std::fs::metadata(path)
        .map_err(|_| (StatusCode::NOT_FOUND, "File not found").into_response())?;
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let size = meta.len();
    let key = path.to_string_lossy().to_string();
    if let Ok(cache) = probe_cache().lock()
        && let Some((m, s, p)) = cache.get(&key)
        && *m == mtime
        && *s == size
    {
        return Ok(p.clone());
    }
    let path_str = key.clone();
    let probe = HlsEngine::probe_video(&path_str, None)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("Probe failed: {e}")).into_response())?;
    let probe = Arc::new(probe);
    if let Ok(mut cache) = probe_cache().lock() {
        cache.insert(key, (mtime, size, probe.clone()));
    }
    Ok(probe)
}

fn probe_json(probe: &ProbeResult, path: &std::path::Path) -> serde_json::Value {
    serde_json::json!({
        "duration": probe.duration,
        "container": probe.container,
        "name": path.file_name().and_then(|n| n.to_str()).unwrap_or(""),
        "streams": probe.streams.iter().map(|stream| {
            serde_json::json!({
                "index": stream.index,
                "track": stream.codec_type,
                "codec": stream.codec_name,
                "channels": if stream.codec_type == "audio" { stream.channels.unwrap_or(2) } else { 0 },
                "width": stream.width,
                "height": stream.height,
                "fps": stream.fps,
                "bitrate": stream.bitrate,
                "lang": stream.lang,
                "default": stream.is_default,
                "profile": stream.profile,
            })
        }).collect::<Vec<_>>()
    })
}

pub async fn local_hls_probe(
    State(state): State<AppState>,
    Query(q): Query<LocalPathQuery>,
) -> Response {
    let path = match resolve_media_path(&state, &q.path).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    match probe_path(&path).await {
        Ok(probe) => axum::Json(probe_json(&probe, &path)).into_response(),
        Err(resp) => resp,
    }
}

fn encode_query_value(value: &str) -> String {
    urlencoding::encode(value).into_owned()
}

fn audio_for(
    probe: &ProbeResult,
    requested: Option<usize>,
) -> Option<usize> {
    let has_audio = probe.streams.iter().any(|s| s.codec_type == "audio");
    if !has_audio {
        return None;
    }
    let default = probe
        .streams
        .iter()
        .find(|s| s.codec_type == "audio")
        .map(|s| s.index);
    requested
        .filter(|idx| {
            probe
                .streams
                .iter()
                .any(|s| s.codec_type == "audio" && s.index == *idx)
        })
        .or(default)
}

pub async fn local_hls_playlist(
    State(state): State<AppState>,
    Query(q): Query<LocalHlsQuery>,
) -> Response {
    let path = match resolve_media_path(&state, &q.path).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let probe = match probe_path(&path).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let segments = HlsEngine::get_segments(probe.duration);
    if segments.is_empty() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "Could not read media duration").into_response();
    }
    let max_duration = segments
        .iter()
        .map(|(_, d)| d.ceil() as u32)
        .max()
        .unwrap_or(4);
    let path_q = encode_query_value(&q.path);
    let mut query = format!("path={path_q}");
    if let Some(audio) = audio_for(&probe, q.audio) {
        query.push_str(&format!("&audio={audio}"));
    }
    if let Some(session) = q.session.as_deref().filter(|s| !s.is_empty()) {
        query.push_str(&format!("&session={}", encode_query_value(session)));
    }
    let mut m3u = String::from("#EXTM3U\n#EXT-X-VERSION:3\n");
    m3u.push_str(&format!("#EXT-X-TARGETDURATION:{max_duration}\n"));
    m3u.push_str("#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n");
    for (i, (_, dur)) in segments.iter().enumerate() {
        m3u.push_str(&format!("#EXTINF:{dur:.6},\nsegment/{i}.ts?{query}\n"));
    }
    m3u.push_str("#EXT-X-ENDLIST\n");
    (
        [
            (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
            (header::CACHE_CONTROL, "no-cache, no-store, must-revalidate"),
        ],
        m3u,
    )
        .into_response()
}

pub async fn local_hls_segment(
    State(state): State<AppState>,
    Path(segment): Path<String>,
    Query(q): Query<LocalHlsQuery>,
) -> Response {
    let seg_index = match segment
        .strip_suffix(".ts")
        .and_then(|s| s.parse::<usize>().ok())
    {
        Some(i) => i,
        None => return (StatusCode::BAD_REQUEST, "Invalid segment").into_response(),
    };
    let path = match resolve_media_path(&state, &q.path).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let probe = match probe_path(&path).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let segments = HlsEngine::get_segments(probe.duration);
    let Some(&(start, duration)) = segments.get(seg_index) else {
        return (StatusCode::NOT_FOUND, "Segment out of bounds").into_response();
    };
    let transcode_profile = {
        let settings = state.settings.read().await;
        settings.transcode_profile.clone()
    };
    let available_hwaccels = crate::routes::system::probe_hwaccel().await;
    let mut config = TranscodeConfig::with_hwaccel(&available_hwaccels, transcode_profile.as_deref());
    config.is_high_bit_depth = probe.has_high_bit_depth_video();
    let audio_stream_index = audio_for(&probe, q.audio);
    let _ = &q.session;
    let input_path = path.to_string_lossy().to_string();
    let mut child = match HlsEngine::transcode_segment(
        &input_path,
        start,
        duration,
        audio_stream_index,
        &config,
        Some(&state.local_hls_procs),
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            if config.uses_hardware_encoder() {
                tracing::warn!(error = %e, "Local hardware transcoding spawn failed, falling back to software");
                config.force_software_encoder("hardware spawn failed");
                match HlsEngine::transcode_segment(
                    &input_path,
                    start,
                    duration,
                    audio_stream_index,
                    &config,
                    Some(&state.local_hls_procs),
                )
                .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
                    }
                }
            } else {
                return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
            }
        }
    };

    if config.uses_hardware_encoder() {
        let mut startup_failed = false;
        for _ in 0..10 {
            match child.inner.try_wait().await {
                Ok(Some(status)) => {
                    if !status.success() {
                        startup_failed = true;
                    }
                    break;
                }
                Ok(None) => {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(_) => {
                    startup_failed = true;
                    break;
                }
            }
        }
        if startup_failed {
            tracing::warn!("Local hardware transcoding crashed on startup, retrying with software");
            config.force_software_encoder("hardware process crashed on startup");
            child = match HlsEngine::transcode_segment(
                &input_path,
                start,
                duration,
                audio_stream_index,
                &config,
                Some(&state.local_hls_procs),
            )
            .await
            {
                Ok(c) => c,
                Err(e) => {
                    return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
                }
            };
        }
    }

    let Some(stdout) = enginefs::hls::TranscodeStream::new(child).await else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "No stdout").into_response();
    };
    let body = Body::from_stream(ReaderStream::new(stdout));
    (
        [
            (header::CONTENT_TYPE, "video/mp2t"),
            (header::CACHE_CONTROL, "private, max-age=3600, immutable"),
        ],
        body,
    )
        .into_response()
}
