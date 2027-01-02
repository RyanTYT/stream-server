//! Shared muxed-segment ffmpeg response helper used by torrent HLS and the
//! MyStremio local-file HLS route.

use axum::{
    body::Body,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use enginefs::{
    hls::{HlsEngine, TranscodeConfig},
    process_registry::ChildRegistry,
};
use std::sync::Arc;
use tokio_util::io::ReaderStream;

/// Spawn a one-shot muxed ffmpeg transcode for a single segment, retrying in
/// software if a hardware encoder fails to spawn or crashes on startup.
pub(crate) async fn stream_transcoded_segment(
    input_path: &str,
    start: f64,
    duration: f64,
    audio_stream_index: Option<usize>,
    mut config: TranscodeConfig,
    registry: &Arc<ChildRegistry>,
    cache_control: &'static str,
) -> Response {
    let mut child = match HlsEngine::transcode_segment(
        input_path,
        start,
        duration,
        audio_stream_index,
        &config,
        Some(registry),
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            if config.uses_hardware_encoder() {
                tracing::warn!(error = %e, "Hardware transcoding spawn failed, falling back to software");
                config.force_software_encoder("hardware spawn failed");
                match HlsEngine::transcode_segment(
                    input_path,
                    start,
                    duration,
                    audio_stream_index,
                    &config,
                    Some(registry),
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

    // Verify a hardware encoder did not crash immediately during startup.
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
            tracing::warn!("Hardware transcoding crashed on startup, retrying with software");
            config.force_software_encoder("hardware process crashed on startup");
            child = match HlsEngine::transcode_segment(
                input_path,
                start,
                duration,
                audio_stream_index,
                &config,
                Some(registry),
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
            (header::CACHE_CONTROL, cache_control),
        ],
        body,
    )
        .into_response()
}
