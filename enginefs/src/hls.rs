use anyhow::{Context, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::pin::Pin;
use std::process::Stdio;
use std::task::Poll;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;

use crate::backend::SubtitleTrack;
use crate::hwaccel::HwAccelConfig;

// HLS config optimized for browser playback
// Native clients use direct streaming, so HLS is browser-only
#[derive(Debug, Clone)]
pub struct TranscodeConfig {
    pub segment_duration: f64,          // 4.0 seconds (HLS V2 optimization)
    pub video_bitrate: String,          // "15M"
    pub audio_bitrate: String,          // "256k"
    pub gop_frames: u32,                // 96 frames (4s @ 24fps)
    pub hwaccel: Option<HwAccelConfig>, // Hardware acceleration config
    pub is_high_bit_depth: bool,        // Input video has high bit depth (10-bit/12-bit)
}

impl Default for TranscodeConfig {
    fn default() -> Self {
        Self {
            segment_duration: 4.0,
            video_bitrate: "15M".to_string(),
            audio_bitrate: "256k".to_string(),
            gop_frames: 96,
            hwaccel: None, // Will be set based on transcode_profile
            is_high_bit_depth: false,
        }
    }
}

impl TranscodeConfig {
    /// Browser-optimized HLS config for maximum compatibility and quality
    pub fn browser() -> Self {
        Self::default()
    }

    /// Create config with hardware acceleration based on available encoders and transcode_profile
    pub fn with_hwaccel(available_hwaccels: &[String], transcode_profile: Option<&str>) -> Self {
        let hwaccel = HwAccelConfig::from_transcode_profile(available_hwaccels, transcode_profile);
        tracing::info!(
            "Using video encoder: {} (hardware: {})",
            hwaccel.name(),
            hwaccel.is_hardware()
        );
        Self {
            hwaccel: Some(hwaccel),
            ..Self::default()
        }
    }

    pub fn uses_hardware_encoder(&self) -> bool {
        self.hwaccel
            .as_ref()
            .map(|hw| hw.is_hardware())
            .unwrap_or(false)
    }

    pub fn force_software_encoder(&mut self, reason: &str) {
        if let Some(hw) = self.hwaccel.as_ref()
            && hw.is_hardware()
        {
            tracing::warn!(
                encoder = %hw.encoder,
                reason = %reason,
                "Falling back to software HLS encoder"
            );
        }
        self.hwaccel = Some(HwAccelConfig::software());
        self.video_bitrate = "8M".to_string();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VideoStream {
    pub index: usize,
    pub codec_type: String, // "video" or "audio"
    pub codec_name: String, // "h264", "aac", etc.
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub channels: Option<u8>,
    pub bitrate: Option<u64>,
    pub fps: Option<f64>,
    pub lang: Option<String>,
    pub is_default: bool,
    pub profile: Option<String>,
    #[serde(default)]
    pub pix_fmt: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeResult {
    pub duration: f64, // seconds
    pub container: String,
    pub streams: Vec<VideoStream>,
}

impl VideoStream {
    pub fn is_high_bit_depth_video(&self) -> bool {
        if self.codec_type != "video" {
            return false;
        }

        self.profile
            .as_deref()
            .map(text_mentions_high_bit_depth)
            .unwrap_or(false)
            || self
                .pix_fmt
                .as_deref()
                .map(text_mentions_high_bit_depth)
                .unwrap_or(false)
    }
}

impl ProbeResult {
    pub fn has_high_bit_depth_video(&self) -> bool {
        self.streams
            .iter()
            .any(VideoStream::is_high_bit_depth_video)
    }

    pub fn is_hls_ready(&self) -> bool {
        self.duration.is_finite()
            && self.duration > 0.0
            && self
                .streams
                .iter()
                .any(|stream| stream.codec_type == "video" || stream.codec_type == "audio")
    }
}

#[derive(Clone)]
pub struct HlsEngine;

#[derive(Debug)]
pub struct TranscodeProcess {
    pub inner: crate::process_registry::TrackedChild,
}

impl TranscodeProcess {
    pub async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.inner.wait().await
    }
}

pub struct TranscodeStream {
    _process: TranscodeProcess,
    stdout: tokio::process::ChildStdout,
}

impl TranscodeStream {
    pub async fn new(process: TranscodeProcess) -> Option<Self> {
        let stdout = process.inner.stdout_take().await?;
        Some(Self {
            _process: process,
            stdout,
        })
    }
}

impl AsyncRead for TranscodeStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stdout).poll_read(cx, buf)
    }
}

impl HlsEngine {
    pub async fn probe_video(
        file_path: &str,
        registry: Option<&std::sync::Arc<crate::process_registry::ChildRegistry>>,
    ) -> Result<ProbeResult> {
        // Extension: when no engine registry is available, use a
        // throwaway one so the child still dies when the probe handle drops.
        let owned_registry;
        let registry = match registry {
            Some(r) => r,
            None => {
                owned_registry = crate::process_registry::ChildRegistry::new();
                &owned_registry
            }
        };
        // Start with a tiny probe budget so startup can happen quickly, then retry only
        // when the first pass does not reveal enough metadata.
        let attempts = [
            (750_000u64, 512_000u64),
            (2_000_000u64, 2_000_000u64),
            (5_000_000u64, 5_000_000u64),
        ];

        for (attempt_idx, (analyzeduration, probesize)) in attempts.iter().copied().enumerate() {
            let probe =
                Self::probe_video_with_limits(file_path, analyzeduration, probesize, registry)
                    .await?;
            let has_streams = !probe.streams.is_empty();
            let knows_container = probe.container != "unknown";
            if has_streams && knows_container {
                tracing::info!(
                    "probe_video: resolved media info on attempt {} (analyzeduration={}, probesize={})",
                    attempt_idx + 1,
                    analyzeduration,
                    probesize
                );
                return Ok(probe);
            }
            tracing::debug!(
                "probe_video: escalating probe budget after attempt {} (streams={}, container={})",
                attempt_idx + 1,
                probe.streams.len(),
                probe.container
            );
        }

        Self::probe_video_with_limits(file_path, 5_000_000, 5_000_000, registry).await
    }

    async fn probe_video_with_limits(
        file_path: &str,
        analyzeduration: u64,
        probesize: u64,
        registry: &std::sync::Arc<crate::process_registry::ChildRegistry>,
    ) -> Result<ProbeResult> {
        let mut cmd = Command::new("ffmpeg");
        cmd.arg("-analyzeduration").arg(analyzeduration.to_string());
        cmd.arg("-probesize").arg(probesize.to_string());
        cmd.arg("-i").arg(file_path);
        cmd.stdout(Stdio::null());
        cmd.stderr(Stdio::piped());

        tracing::debug!(
            "Spawning ffmpeg probe command with analyzeduration={} probesize={} path={}",
            analyzeduration,
            probesize,
            file_path
        );
        let mut child = cmd.spawn().context("Failed to spawn ffmpeg")?;
        let stderr = child.stderr.take().context("Failed to capture stderr")?;
        // Extension: register the probe child so engine removal
        // kills it instead of leaving it stalled on a stream that can never
        // produce the requested pieces. `kill_on_drop` also covers the cancel
        // path: when the probing request is aborted (client disconnect,
        // shutdown), the dropped future would otherwise deregister the child
        // and leave the stalled ffmpeg orphaned — so cancellation must kill.
        // For a probe that finished normally the kill is a no-op (already
        // exited), so this is safe for both paths.
        let child = registry.track(child, true).await;
        let mut reader = BufReader::new(stderr).lines();

        let mut duration = 0.0;
        let mut container = "unknown".to_string();
        let mut streams = Vec::new();

        let re_duration = Regex::new(r"Duration: (\d{2}):(\d{2}):(\d{2}(\.\d+)?)")?;
        let re_input = Regex::new(r"Input #0, ([^,]+),")?;
        // ffmpeg 7.x adds a stream-id token for mov/mp4 demuxing
        // ("Stream #0:0[0x1](und):") — tolerate it between the index and lang.
        let re_stream =
            Regex::new(r"Stream #\d+:(\d+)(?:\[[^\]]*\])?(?:\(([^)]+)\))?: (Video|Audio): ([^,]+)")?;
        let re_dim = Regex::new(r"(\d{3,4})x(\d{3,4})")?;
        let re_fps = Regex::new(r"(\d+(\.\d+)?) fps")?;
        let re_bitrate = Regex::new(r"(\d+) kb/s")?;
        let re_channels = Regex::new(r"(\d+)\s+channels?")?;

        while let Ok(Some(line)) = reader.next_line().await {
            let line = line.trim();

            if let Some(caps) = re_input.captures(line)
                && let Some(formats) = caps.get(1)
            {
                let fmts = formats.as_str().to_lowercase();
                if fmts.contains("mp4") {
                    container = "mp4".to_string();
                } else if fmts.contains("matroska") {
                    container = "matroska".to_string();
                } else {
                    container = fmts.split(',').next().unwrap_or("unknown").to_string();
                }
            }

            if let Some(caps) = re_duration.captures(line) {
                let h: f64 = caps[1].parse().unwrap_or(0.0);
                let m: f64 = caps[2].parse().unwrap_or(0.0);
                let s: f64 = caps[3].parse().unwrap_or(0.0);
                duration = h * 3600.0 + m * 60.0 + s;
            }

            if let Some(caps) = re_stream.captures(line) {
                let index: usize = caps[1].parse().unwrap_or(0);
                let lang = caps.get(2).map(|m| m.as_str().to_string());
                let type_str = caps[3].to_lowercase();
                let raw_codec_desc = caps[4].to_string();
                let codec_name = raw_codec_desc
                    .split_whitespace()
                    .next()
                    .unwrap_or("unknown")
                    .to_lowercase();

                let profile = if let Some(start) = raw_codec_desc.find('(') {
                    if let Some(end) = raw_codec_desc.find(')') {
                        if start < end {
                            Some(raw_codec_desc[start + 1..end].to_string())
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };

                let width = re_dim.captures(line).and_then(|c| c[1].parse().ok());
                let height = re_dim.captures(line).and_then(|c| c[2].parse().ok());
                let fps = re_fps.captures(line).and_then(|c| c[1].parse().ok());
                let channels = parse_audio_channels(line, &re_channels);
                let pix_fmt = if type_str == "video" {
                    parse_video_pixel_format(line)
                } else {
                    None
                };
                let bitrate = re_bitrate
                    .captures(line)
                    .and_then(|c| c[1].parse().ok().map(|kb: u64| kb * 1000));

                streams.push(VideoStream {
                    index,
                    codec_type: type_str,
                    codec_name,
                    width,
                    height,
                    channels,
                    bitrate,
                    fps,
                    lang,
                    is_default: line.contains("(default)"),
                    profile,
                    pix_fmt,
                });
            }
        }

        let status = child.wait().await;
        tracing::debug!("ffmpeg probe finished with status: {:?}", status);
        Ok(ProbeResult {
            duration,
            container,
            streams,
        })
    }

    pub fn get_segments(duration: f64) -> Vec<(f64, f64)> {
        // Longer segments (4.0s) reduce overhead and improve stability
        // Matched HLS V2 implementation
        let segment_duration = 4.0;
        let count = (duration / segment_duration).ceil() as usize;
        let mut segments = Vec::new();
        for i in 0..count {
            let start = i as f64 * segment_duration;
            let dur = if start + segment_duration > duration {
                duration - start
            } else {
                segment_duration
            };
            segments.push((start, dur));
        }
        segments
    }

    pub fn get_master_playlist(
        probe: &ProbeResult,
        info_hash: &str,
        file_idx: usize,
        base_url: &str,
        query_str: &str,
        subtitle_tracks: &[SubtitleTrack],
    ) -> String {
        let config = TranscodeConfig::browser();
        let mut m3u = String::from("#EXTM3U\n#EXT-X-VERSION:4\n");

        // Subtitles Group
        let subs_group_id = "subs";
        let mut has_subtitles = false;

        for (i, sub) in subtitle_tracks.iter().enumerate() {
            has_subtitles = true;
            let lang = "und"; // We don't have lang in SubtitleTrack yet, default to und
            let name = &sub.name;
            let is_default = if i == 0 { "YES" } else { "NO" };
            let is_autoselect = "YES"; // Always autoselect for now to Ensure player sees them

            // URI for VTT subtitles
            // Uses the existing VTT endpoint: /{infoHash}/{fileIdx}/subtitles.vtt
            // But we need to use the sub.id which is the file_idx for the subtitle file
            let sub_uri = format!(
                "{}/{}/{}/subtitles.vtt?{}",
                base_url, info_hash, sub.id, query_str
            );

            m3u.push_str(&format!(
                "#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"{}\",LANGUAGE=\"{}\",NAME=\"{}\",DEFAULT={},AUTOSELECT={},URI=\"{}\"\n",
                subs_group_id, lang, name, is_default, is_autoselect, sub_uri
            ));
        }

        // Audio is muxed with video into each segment, so the master playlist
        // exposes one variant playlist. Alternate audio tracks are selected via
        // the `audio=<global stream index>` query parameter (the player gets
        // the stream list from /hlsv2/probe and reloads HLS with it).
        let has_audio = probe.streams.iter().any(|s| s.codec_type == "audio");

        // Video stream with audio group reference
        let bandwidth = if config.video_bitrate.ends_with("M") {
            config
                .video_bitrate
                .trim_end_matches("M")
                .parse::<u64>()
                .unwrap_or(12)
                * 1_000_000
        } else {
            12_000_000
        };

        // High profile codecs for browser
        let codecs = if has_audio {
            "avc1.640028,mp4a.40.2" // High Profile Level 4.0 + AAC-LC
        } else {
            "avc1.640028"
        };
        let mut line = format!(
            "#EXT-X-STREAM-INF:BANDWIDTH={},CODECS=\"{}\"",
            bandwidth, codecs
        );
        if has_subtitles {
            line.push_str(&format!(",SUBTITLES=\"{}\"", subs_group_id));
        }
        m3u.push_str(&line);
        m3u.push('\n');

        // Video stream playlist URL
        m3u.push_str(&format!(
            "{}/hlsv2/{}/{}/stream-0.m3u8?{}\n",
            base_url, info_hash, file_idx, query_str
        ));

        m3u
    }

    pub fn get_stream_playlist(
        probe: &ProbeResult,
        _stream_idx: usize,
        segment_base_url: &str,
        audio_track_idx: Option<usize>,
        query_str: &str,
    ) -> String {
        let segments = Self::get_segments(probe.duration);

        if segments.is_empty() {
            // Keep the media playlist reloadable while torrent metadata is still
            // arriving. An empty VOD playlist with ENDLIST makes clients stop.
            let mut m3u = String::from("#EXTM3U\n");
            m3u.push_str("#EXT-X-VERSION:3\n");
            m3u.push_str("#EXT-X-TARGETDURATION:2\n");
            m3u.push_str("#EXT-X-MEDIA-SEQUENCE:0\n");
            return m3u;
        }

        // Calculate max duration for target duration
        let max_duration = segments
            .iter()
            .map(|(_, dur)| dur.ceil() as u32)
            .max()
            .unwrap_or(4);

        let mut m3u = String::from("#EXTM3U\n");
        m3u.push_str("#EXT-X-VERSION:3\n");
        m3u.push_str(&format!("#EXT-X-TARGETDURATION:{}\n", max_duration));
        m3u.push_str("#EXT-X-MEDIA-SEQUENCE:0\n");
        m3u.push_str("#EXT-X-PLAYLIST-TYPE:VOD\n");

        // MPEG-TS segments (no init segment required)
        for (i, (_start, dur)) in segments.iter().enumerate() {
            m3u.push_str(&format!("#EXTINF:{:.6},\n", dur));
            let filename = if let Some(audio_idx) = audio_track_idx {
                format!(
                    "{}audio-{}-{}.ts?{}",
                    segment_base_url, audio_idx, i, query_str
                )
            } else {
                format!("{}{}.ts?{}", segment_base_url, i, query_str)
            };
            m3u.push_str(&format!("{}\n", filename));
        }
        m3u.push_str("#EXT-X-ENDLIST\n");
        m3u
    }


    /// Start a continuous segmenter that encodes the full remainder of the
    /// input into `seg-{start_number}.ts`, `seg-{start_number+1}.ts`, ... in
    /// the directory of `output_pattern`. All segments share one encoder clock
    /// (same input timestamps via `-copyts`) so remote HLS playback cannot drift
    /// between audio and video.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_hls_segmenter(
        input_path: &str,
        start: f64,
        audio_stream_index: Option<usize>,
        config: &TranscodeConfig,
        output_pattern: &str,
        start_number: usize,
        segment_duration: f64,
        registry: Option<&std::sync::Arc<crate::process_registry::ChildRegistry>>,
    ) -> anyhow::Result<TranscodeProcess> {
        let mut cmd = build_transcode_command(
            input_path,
            start,
            None,
            audio_stream_index,
            config,
            true,
        );
        let force_key_frames = format!("expr:gte(t,n_forced*{:.3})", segment_duration);
        cmd.args(["-force_key_frames", &force_key_frames]);
        cmd.args([
            "-f",
            "segment",
            "-segment_format",
            "mpegts",
            "-segment_time",
            &format!("{:.3}", segment_duration),
            "-segment_start_number",
            &start_number.to_string(),
            "-segment_format_options",
            "mpegts_copyts=1",
            output_pattern,
        ]);

        tracing::info!(
            input = %input_path,
            start = start,
            audio = ?audio_stream_index,
            encoder = %config.hwaccel.as_ref().map(|h| h.name()).unwrap_or("default"),
            hardware = config.uses_hardware_encoder(),
            pattern = %output_pattern,
            "Starting continuous HLS segmenter"
        );

        #[allow(clippy::zombie_processes)]
        let mut child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("Failed to spawn continuous HLS ffmpeg: {:?}", cmd))?;

        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    if !line.trim().is_empty() {
                        tracing::warn!("FFmpeg HLS session stderr: {}", line.trim());
                    }
                    line.clear();
                }
            });
        }

        let owned_registry;
        let registry = match registry {
            Some(r) => r,
            None => {
                owned_registry = crate::process_registry::ChildRegistry::new();
                &owned_registry
            }
        };
        let child = registry.track(child, true).await;
        Ok(TranscodeProcess { inner: child })
    }

    /// Transcode one HLS segment with video and (optional) audio muxed into a
    /// single MPEG-TS. Running one FFmpeg instance per segment keeps the two
    /// tracks' timestamps aligned; separate video/audio processes produced
    /// segment-start drift that WebKit rendered as A/V desync.
    pub async fn transcode_segment(
        input_path: &str,
        start: f64,
        duration: f64,
        audio_stream_index: Option<usize>,
        config: &TranscodeConfig,
        registry: Option<&std::sync::Arc<crate::process_registry::ChildRegistry>>,
    ) -> anyhow::Result<TranscodeProcess> {
        let mut cmd = build_transcode_command(
            input_path,
            start,
            Some(duration),
            audio_stream_index,
            config,
            false,
        );

        cmd.args(["-mpegts_copyts", "1", "-f", "mpegts", "pipe:1"]);

        tracing::debug!("FFmpeg muxed segment command (HLS V2): {:?}", cmd);

        #[allow(clippy::zombie_processes)]
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("Failed to spawn ffmpeg for segment: {:?}", cmd))?;

        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    if !line.trim().is_empty() {
                        tracing::warn!("FFmpeg segment stderr: {}", line.trim());
                    }
                    line.clear();
                }
            });
        }

        let owned_registry;
        let registry = match registry {
            Some(r) => r,
            None => {
                owned_registry = crate::process_registry::ChildRegistry::new();
                &owned_registry
            }
        };
        let child = registry.track(child, true).await;

        Ok(TranscodeProcess { inner: child })
    }

}

fn build_transcode_command(
    input_path: &str,
    start: f64,
    duration: Option<f64>,
    audio_stream_index: Option<usize>,
    config: &TranscodeConfig,
    realtime: bool,
) -> tokio::process::Command {
        let mut cmd = tokio::process::Command::new("ffmpeg");
        configure_low_impact_ffmpeg(&mut cmd);

        cmd.args(["-loglevel", "warning"]);
        cmd.args(["-fflags", "+genpts+discardcorrupt"]);
        cmd.args(["-analyzeduration", "2000000", "-probesize", "2000000"]);

        let use_hw_decoding = if let Some(ref hw) = config.hwaccel {
            if hw.is_hardware() && config.is_high_bit_depth {
                hw.hwaccel.as_deref() != Some("qsv")
            } else {
                hw.is_hardware()
            }
        } else {
            false
        };

        if use_hw_decoding && let Some(ref hw) = config.hwaccel {
            if let Some(ref accel) = hw.hwaccel {
                cmd.args(["-hwaccel", accel]);
            }
            if let Some(ref device) = hw.device {
                cmd.args(["-hwaccel_device", device]);
            }
        }

        // Accurate input seek + -copyts preserves the source timestamps for
        // both tracks, and -to cuts on an absolute timeline boundary so all
        // segments share one continuous (source) clock.
        if let Some(ref hw) = config.hwaccel {
            if hw.encoder == "h264_vaapi" {
                if let Some(ref device) = hw.device {
                    cmd.arg("-vaapi_device").arg(device);
                }
            }
        }
        if start > 0.0 {
            cmd.arg("-ss").arg(format!("{:.3}", start));
        }
        if realtime {
            // Pace the continuous segmenter at ~1x source speed so it cannot
            // race ahead of playback (unbounded CPU and pruning of segments the
            // player has not requested yet).
            cmd.arg("-re");
        }
        cmd.arg("-i").arg(input_path);
        cmd.arg("-copyts");
        if let Some(duration) = duration {
            let end = format!("{:.3}", start + duration);
            cmd.args(["-to", &end]);
        }

        let threads = video_thread_count(config);
        cmd.args(["-threads", &threads]);

        cmd.args(["-max_muxing_queue_size", "2048"]);
        cmd.args(["-ignore_unknown"]);
        cmd.args(["-map_metadata", "-1", "-map_chapters", "-1"]);
        cmd.args(["-map", "-0:d?", "-map", "-0:t?"]);

        cmd.args(["-map", "0:v:0"]);
        if let Some(audio_idx) = audio_stream_index {
            cmd.arg("-map").arg(format!("0:{}", audio_idx));
            cmd.args(["-sn"]);
        } else {
            cmd.args(["-an", "-sn"]);
        }

        let is_hw_encoder = config
            .hwaccel
            .as_ref()
            .map(|hw| hw.is_hardware())
            .unwrap_or(false);

        if let Some(ref hw) = config.hwaccel {
            cmd.args(["-c:v", &hw.encoder]);
            for arg in &hw.extra_args {
                cmd.arg(arg);
            }
            if !hw.is_hardware() {
                let pix_fmt = hw.pix_fmt.as_deref().unwrap_or("yuv420p");
                let filter = software_video_filter(pix_fmt);
                cmd.arg("-vf").arg(&filter);
                cmd.args(["-profile:v", "high", "-level", "51"]);
                tracing::info!(
                    threads = %threads,
                    filter = %filter,
                    "Configured low-impact software HLS muxed transcode"
                );
            } else if hw.encoder == "h264_vaapi" {
                // VAAPI encoders need frames uploaded to the hardware device.
                cmd.arg("-vf").arg(
                    "scale=w='min(1920,iw)':h=-2:flags=fast_bilinear,format=nv12,hwupload",
                );
            } else if config.is_high_bit_depth {
                let pix_fmt = hw.pix_fmt.as_deref().unwrap_or("nv12");
                cmd.arg("-pix_fmt").arg(pix_fmt);
            } else if let Some(ref pix_fmt) = hw.pix_fmt {
                cmd.arg("-pix_fmt").arg(pix_fmt);
            }
        } else {
            let filter = software_video_filter("yuv420p");
            cmd.arg("-vf").arg(&filter);
            cmd.args([
                "-c:v",
                "libx264",
                "-preset:v",
                "veryfast",
                "-profile:v",
                "high",
                "-tune:v",
                "zerolatency",
                "-level",
                "51",
            ]);
            tracing::info!(
                threads = %threads,
                filter = %filter,
                "Configured low-impact software HLS muxed transcode"
            );
        }

        let gop = config.gop_frames.to_string();
        if !is_hw_encoder {
            cmd.args(["-sc_threshold", "0"]);
        }
        cmd.args(["-g", &gop, "-keyint_min", &gop]);

        let is_vaapi = config
            .hwaccel
            .as_ref()
            .is_some_and(|hw| hw.encoder == "h264_vaapi");
        if !is_vaapi {
            let video_bitrate_num = config
                .video_bitrate
                .trim_end_matches('M')
                .parse::<u32>()
                .unwrap_or(15);
            let bufsize = video_bitrate_num * 2;
            cmd.args(["-b:v", &format!("{}", video_bitrate_num * 1_000_000)]);
            cmd.args(["-maxrate", &format!("{}", video_bitrate_num * 1_000_000)]);
            cmd.args(["-bufsize", &format!("{}", bufsize * 1_000_000)]);
        }

        if audio_stream_index.is_some() {
            // Do NOT reset audio timestamps with first_pts=0/apad here: that
            // shifted audio independently of the video track. async=1 keeps
            // source timestamps and resamples any small encoder-delay gap.
            cmd.args([
                "-c:a",
                "aac",
                "-af",
                "aresample=async=1",
                "-ac",
                "2",
                "-b:a",
                &config.audio_bitrate,
            ]);
        }

    cmd
}
fn configure_low_impact_ffmpeg(_cmd: &mut Command) {
    #[cfg(windows)]
    {
        const BELOW_NORMAL_PRIORITY_CLASS: u32 = 0x0000_4000;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        _cmd.creation_flags(BELOW_NORMAL_PRIORITY_CLASS | CREATE_NO_WINDOW);
    }
}

fn video_thread_count(config: &TranscodeConfig) -> String {
    if config.uses_hardware_encoder() {
        return "0".to_string();
    }

    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .saturating_sub(2)
        .clamp(1, 4);
    threads.to_string()
}

fn software_video_filter(pix_fmt: &str) -> String {
    format!("scale=w='min(1920,iw)':h=-2:flags=fast_bilinear,format={pix_fmt}")
}

fn parse_audio_channels(line: &str, re_channels: &Regex) -> Option<u8> {
    let line = line.to_lowercase();
    if line.contains("mono") {
        return Some(1);
    }
    if line.contains("stereo") {
        return Some(2);
    }
    if line.contains("5.1") {
        return Some(6);
    }
    if line.contains("7.1") {
        return Some(8);
    }
    re_channels
        .captures(&line)
        .and_then(|caps| caps.get(1))
        .and_then(|m| m.as_str().parse::<u8>().ok())
}

fn parse_video_pixel_format(line: &str) -> Option<String> {
    let (_, video_desc) = line.split_once("Video:")?;
    let pix_fmt = video_desc.split(',').nth(1)?.trim();
    let pix_fmt = pix_fmt
        .split(['(', ' '])
        .next()
        .unwrap_or(pix_fmt)
        .trim()
        .to_ascii_lowercase();
    (!pix_fmt.is_empty()).then_some(pix_fmt)
}

fn text_mentions_high_bit_depth(value: &str) -> bool {
    let value = value.to_ascii_lowercase();
    value.contains("main 10")
        || value.contains("main10")
        || value.contains("high 10")
        || value.contains("high10")
        || value.contains("10 bit")
        || value.contains("10-bit")
        || value.contains("12 bit")
        || value.contains("12-bit")
        || value.contains("p010")
        || value.contains("p016")
        || value.contains("yuv420p10")
        || value.contains("yuv422p10")
        || value.contains("yuv444p10")
        || value.contains("yuv420p12")
        || value.contains("yuv422p12")
        || value.contains("yuv444p12")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn video_stream(profile: Option<&str>, pix_fmt: Option<&str>) -> VideoStream {
        VideoStream {
            index: 0,
            codec_type: "video".to_string(),
            codec_name: "hevc".to_string(),
            width: Some(3840),
            height: Some(2160),
            channels: None,
            bitrate: None,
            fps: Some(23.976),
            lang: None,
            is_default: true,
            profile: profile.map(str::to_string),
            pix_fmt: pix_fmt.map(str::to_string),
        }
    }

    #[test]
    fn parses_ffmpeg_video_pixel_format() {
        let line = "Stream #0:0: Video: hevc (Main 10), yuv420p10le(tv), 3840x2160, 23.98 fps";
        assert_eq!(
            parse_video_pixel_format(line).as_deref(),
            Some("yuv420p10le")
        );
    }

    #[test]
    fn detects_high_bit_depth_from_profile_or_pixel_format() {
        assert!(video_stream(Some("Main 10"), None).is_high_bit_depth_video());
        assert!(video_stream(None, Some("p010le")).is_high_bit_depth_video());
        assert!(!video_stream(Some("High"), Some("yuv420p")).is_high_bit_depth_video());
    }

    fn probe_with_audio() -> ProbeResult {
        let mut audio = video_stream(None, None);
        audio.index = 1;
        audio.codec_type = "audio".to_string();
        audio.codec_name = "aac".to_string();
        audio.width = None;
        audio.height = None;
        audio.channels = Some(2);
        audio.fps = None;
        audio.lang = Some("eng".to_string());
        ProbeResult {
            duration: 10.0,
            container: "matroska".to_string(),
            streams: vec![video_stream(None, None), audio],
        }
    }

    #[test]
    fn master_playlist_muxes_audio_without_alternate_audio_group() {
        let playlist = HlsEngine::get_master_playlist(
            &probe_with_audio(),
            "a".repeat(40).as_str(),
            0,
            "http://127.0.0.1:11470",
            "",
            &[],
        );
        assert!(!playlist.contains("TYPE=AUDIO"));
        assert!(!playlist.contains("AUDIO=\""));
        assert!(playlist.contains("CODECS=\"avc1.640028,mp4a.40.2\""));
        assert!(playlist.contains("/stream-0.m3u8?"));
    }

    #[test]
    fn continuous_segmenter_command_uses_realtime_pacing_and_vaapi_upload() {
        let config = TranscodeConfig {
            hwaccel: Some(HwAccelConfig::vaapi()),
            ..TranscodeConfig::default()
        };
        let cmd = build_transcode_command("/tmp/in.mkv", 0.0, None, Some(1), &config, true);
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        let re = args.iter().position(|a| a == "-re").expect("-re missing");
        let input = args.iter().position(|a| a == "-i").expect("-i missing");
        assert!(re < input, "-re must precede -i");
        assert!(args.iter().any(|a| a == "-vaapi_device"));
        let rc = args
            .iter()
            .position(|a| a == "-rc_mode")
            .expect("-rc_mode missing");
        assert_eq!(args[rc + 1], "CQP");
        assert!(args.iter().any(|a| a == "-qp"));
        assert!(!args.iter().any(|a| a == "-b:v"));
        assert!(!args.iter().any(|a| a == "-maxrate"));
        let vf = args.iter().position(|a| a == "-vf").expect("-vf missing");
        assert!(args[vf + 1].contains("hwupload"));
        assert!(!args[vf + 1].contains("yuv420p"));
    }

    #[test]
    fn single_segment_command_has_no_realtime_pacing() {
        let config = TranscodeConfig::default();
        let cmd = build_transcode_command("/tmp/in.mkv", 4.0, Some(4.0), Some(1), &config, false);
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(!args.iter().any(|a| a == "-re"));
    }

    #[test]
    fn stream_playlist_segments_carry_audio_query() {
        let playlist = HlsEngine::get_stream_playlist(
            &probe_with_audio(),
            0,
            "http://127.0.0.1:11470/hlsv2/aa/0/",
            None,
            "audio=1",
        );
        assert!(playlist.lines().any(|l| l.ends_with("0.ts?audio=1")));
        assert!(playlist.lines().any(|l| l.ends_with("2.ts?audio=1")));
    }
}
