// MyStremio extension: persistent HLS transcode sessions.
//
// Instead of spawning one ffmpeg per segment (independent encoder clocks that
// drift), a session keeps one continuous ffmpeg process writing
// `seg-{n}.ts` files into a temp directory. Segment requests wait for their
// file, optionally restart the segmenter on a seek, and can pause/resume it
// with SIGSTOP/SIGCONT so a paused video doesn't keep transcoding ahead.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use enginefs::hls::{HlsEngine, TranscodeConfig};
use enginefs::process_registry::ChildRegistry;
use tokio::sync::{Mutex, Notify};

const MAX_FORWARD_JUMP: usize = 8;
const RETAIN_BEHIND: usize = 24;
const SESSION_IDLE: Duration = Duration::from_secs(600);
const SEGMENT_TIMEOUT: Duration = Duration::from_secs(180);
const POLL_INTERVAL: Duration = Duration::from_millis(30);
/// How long a pause request waits with no pending segment requests before
/// stopping ffmpeg, so a follow-up request issued by the player after
/// receiving the previous segment doesn't get blocked by SIGSTOP.
const PAUSE_SETTLE: Duration = Duration::from_millis(250);

pub type SessionResult<T> = Result<T, (StatusCode, String)>;

struct SessionState {
    dir: PathBuf,
    process: Option<enginefs::hls::TranscodeProcess>,
    pid: Option<u32>,
    spawned_from: Option<usize>,
    audio_stream_index: Option<usize>,
    input_path: Option<String>,
    paused: bool,
    pause_requested: bool,
    stopped: bool,
    force_software: bool,
    failures: u32,
    last_requested: Option<usize>,
    last_exit: Option<std::process::ExitStatus>,
    last_activity: Instant,
    /// Segments below this index have been pruned; requesting one requires a
    /// respawn instead of waiting for the segmenter to encode forward to it.
    pruned_before: usize,
    info_hash: Option<String>,
    file_idx: Option<usize>,
}

struct Session {
    state: Mutex<SessionState>,
    /// Segment requests currently being served/waiting. A pause is held off
    /// until this reaches zero so the player isn't left with an unanswered
    /// segment request when ffmpeg is SIGSTOP'd.
    pending_requests: AtomicUsize,
    request_done: Notify,
}

struct PendingRequest<'a> {
    session: &'a Session,
}

impl<'a> PendingRequest<'a> {
    fn new(session: &'a Session) -> Self {
        session.pending_requests.fetch_add(1, Ordering::SeqCst);
        Self { session }
    }
}

impl Drop for PendingRequest<'_> {
    fn drop(&mut self) {
        if self.session.pending_requests.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.session.request_done.notify_waiters();
        }
    }
}

pub struct SegmentRequest {
    pub session_id: String,
    pub seg_index: usize,
    pub start: f64,
    pub info_hash: String,
    pub file_idx: usize,
    pub input_path: String,
    pub audio_stream_index: Option<usize>,
    pub config: TranscodeConfig,
    pub registry: Arc<ChildRegistry>,
}

pub struct HlsSessionManager {
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    root: PathBuf,
}

impl HlsSessionManager {
    pub fn new() -> Arc<Self> {
        let root = std::env::temp_dir().join(format!(
            "mystremio-hls-sessions-{}",
            std::process::id()
        ));
        let _ = std::fs::create_dir_all(&root);
        let manager = Arc::new(Self {
            sessions: Mutex::new(HashMap::new()),
            root,
        });
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let weak = Arc::downgrade(&manager);
            handle.spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(60));
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let Some(manager) = weak.upgrade() else {
                        break;
                    };
                    manager.sweep().await;
                }
            });
        }
        manager
    }

    pub async fn request_segment(&self, req: SegmentRequest) -> SessionResult<Vec<u8>> {
        if !valid_session_id(&req.session_id) {
            return Err((StatusCode::BAD_REQUEST, "Invalid session id".into()));
        }
        let session = self.get_or_create(&req.session_id).await?;
        let _pending = PendingRequest::new(&session);
        let deadline = Instant::now() + SEGMENT_TIMEOUT;
        let mut first_iteration = true;
        let mut forward_jump = false;

        loop {
            let mut ready: Option<Vec<u8>> = None;
            {
                let mut st = session.state.lock().await;
                if st.stopped {
                    return Err((StatusCode::GONE, "Session stopped".into()));
                }
                st.last_activity = Instant::now();
                if first_iteration {
                    forward_jump = st
                        .last_requested
                        .is_some_and(|prev| req.seg_index > prev + MAX_FORWARD_JUMP);
                    st.last_requested = Some(req.seg_index);
                    first_iteration = false;
                }
                refresh_exit(&mut st).await;

                // A paused session may still receive a prefetch/retry segment
                // request from the player. Wake ffmpeg to serve it, then let
                // finish_pause stop it again once the player goes quiet.
                #[cfg(unix)]
                if st.paused {
                    if let Some(pid) = st.pid {
                        unsafe {
                            libc::kill(pid as i32, libc::SIGCONT);
                        }
                        st.paused = false;
                        if st.pause_requested {
                            tokio::spawn(finish_pause(session.clone()));
                        }
                    }
                }

                if let Some(bytes) = read_complete(&st, req.seg_index).await {
                    st.failures = 0;
                    ready = Some(bytes);
                } else if Instant::now() >= deadline {
                    return Err((
                        StatusCode::GATEWAY_TIMEOUT,
                        format!("Timed out waiting for segment {}", req.seg_index),
                    ));
                } else {
                    let params_changed = st.spawned_from.is_some()
                        && (st.audio_stream_index != req.audio_stream_index
                            || st.input_path.as_deref() != Some(req.input_path.as_str()));
                    let was_pruned = req.seg_index < st.pruned_before;
                    if st.process.is_some() {
                        let started = st.spawned_from.unwrap_or(req.seg_index);
                        if params_changed
                            || req.seg_index < started
                            || forward_jump
                            || was_pruned
                        {
                            spawn_at(&mut st, &req, params_changed, true).await?;
                            forward_jump = false;
                        }
                    } else if params_changed
                        || st.spawned_from.is_none()
                        || st.spawned_from != Some(req.seg_index)
                        || was_pruned
                    {
                        spawn_at(&mut st, &req, params_changed, true).await?;
                        forward_jump = false;
                    } else {
                        // Same start segment, process exited before the segment
                        // was complete: hardware first falls back to software,
                        // then one retry of the software path.
                        let hw_configured = req.config.uses_hardware_encoder();
                        if st.failures == 0 && hw_configured && !st.force_software {
                            tracing::warn!(
                                session = %req.session_id,
                                segment = req.seg_index,
                                "Hardware HLS session exited before output; retrying with software"
                            );
                            st.force_software = true;
                        }
                        st.failures += 1;
                        if st.failures >= 2 {
                            let status = st
                                .last_exit
                                .map(|s| s.to_string())
                                .unwrap_or_else(|| "unknown".into());
                            return Err((
                                StatusCode::INTERNAL_SERVER_ERROR,
                                format!(
                                    "FFmpeg HLS session exited before producing segment {} ({})",
                                    req.seg_index, status
                                ),
                            ));
                        }
                        spawn_at(&mut st, &req, false, false).await?;
                    }
                }
            }

            if let Some(bytes) = ready {
                self.prune_segments(&req.session_id, req.seg_index).await;
                return Ok(bytes);
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    pub async fn pause(&self, id: &str) -> SessionResult<()> {
        if !valid_session_id(id) {
            return Err((StatusCode::BAD_REQUEST, "Invalid session id".into()));
        }
        let Some(session) = self.find(id).await else {
            return Ok(());
        };
        let should_spawn = {
            let mut st = session.state.lock().await;
            if st.stopped {
                return Ok(());
            }
            st.last_activity = Instant::now();
            if st.paused || st.pause_requested || st.pid.is_none() {
                false
            } else {
                st.pause_requested = true;
                true
            }
        };
        if should_spawn {
            tokio::spawn(finish_pause(session));
        }
        Ok(())
    }

    /// Refresh a session's idle deadline while the player is paused. Returns
    /// whether the session still exists so the client can recreate it on resume.
    pub async fn heartbeat(&self, id: &str) -> SessionResult<bool> {
        if !valid_session_id(id) {
            return Err((StatusCode::BAD_REQUEST, "Invalid session id".into()));
        }
        let Some(session) = self.find(id).await else {
            return Ok(false);
        };
        let mut st = session.state.lock().await;
        if st.stopped {
            return Ok(false);
        }
        st.last_activity = Instant::now();
        Ok(true)
    }

    pub async fn target(&self, id: &str) -> Option<(String, usize)> {
        let session = self.find(id).await?;
        let st = session.state.lock().await;
        Some((st.info_hash.clone()?, st.file_idx?))
    }

    pub async fn resume(&self, id: &str) -> SessionResult<bool> {
        if !valid_session_id(id) {
            return Err((StatusCode::BAD_REQUEST, "Invalid session id".into()));
        }
        let Some(session) = self.find(id).await else {
            return Ok(false);
        };
        let mut st = session.state.lock().await;
        if st.stopped {
            return Ok(false);
        }
        st.last_activity = Instant::now();
        st.pause_requested = false;
        #[cfg(unix)]
        if let Some(pid) = st.pid {
            if st.paused {
                unsafe {
                    libc::kill(pid as i32, libc::SIGCONT);
                }
                st.paused = false;
            }
        }
        session.request_done.notify_waiters();
        Ok(true)
    }

    pub async fn stop(&self, id: &str) -> SessionResult<()> {
        if !valid_session_id(id) {
            return Err((StatusCode::BAD_REQUEST, "Invalid session id".into()));
        }
        self.remove(id).await;
        Ok(())
    }

    pub async fn status(&self, id: &str) -> SessionResult<serde_json::Value> {
        if !valid_session_id(id) {
            return Err((StatusCode::BAD_REQUEST, "Invalid session id".into()));
        }
        let Some(session) = self.find(id).await else {
            return Ok(serde_json::json!({ "state": "idle" }));
        };
        let mut st = session.state.lock().await;
        refresh_exit(&mut st).await;
        let state = if st.stopped {
            "stopped"
        } else if st.process.is_none() {
            "idle"
        } else if st.paused {
            "paused"
        } else if st.pause_requested {
            "pausing"
        } else {
            "playing"
        };
        Ok(serde_json::json!({
            "state": state,
            "segmentStart": st.spawned_from,
            "pid": st.pid,
        }))
    }

    async fn find(&self, id: &str) -> Option<Arc<Session>> {
        self.sessions.lock().await.get(id).cloned()
    }

    async fn get_or_create(&self, id: &str) -> SessionResult<Arc<Session>> {
        let mut sessions = self.sessions.lock().await;
        if let Some(session) = sessions.get(id).cloned() {
            return Ok(session);
        }
        let dir = self.root.join(id);
        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        remove_files_from(&dir, 0).await;
        let session = Arc::new(Session {
            state: Mutex::new(SessionState {
                dir,
                process: None,
                pid: None,
                spawned_from: None,
                audio_stream_index: None,
                input_path: None,
                paused: false,
                pause_requested: false,
                stopped: false,
                force_software: false,
                failures: 0,
                last_requested: None,
                last_exit: None,
                last_activity: Instant::now(),
                pruned_before: 0,
                info_hash: None,
                file_idx: None,
            }),
            pending_requests: AtomicUsize::new(0),
            request_done: Notify::new(),
        });
        sessions.insert(id.to_string(), session.clone());
        Ok(session)
    }

    async fn remove(&self, id: &str) {
        let Some(session) = self.sessions.lock().await.remove(id) else {
            return;
        };
        let mut st = session.state.lock().await;
        st.stopped = true;
        st.pause_requested = false;
        if let Some(process) = st.process.take() {
            process.inner.kill_and_wait().await;
        }
        st.pid = None;
        let dir = st.dir.clone();
        drop(st);
        let _ = tokio::fs::remove_dir_all(dir).await;
    }

    async fn sweep(&self) {
        let now = Instant::now();
        let entries: Vec<(String, Arc<Session>)> = {
            let sessions = self.sessions.lock().await;
            sessions
                .iter()
                .map(|(id, session)| (id.clone(), session.clone()))
                .collect()
        };
        for (id, session) in entries {
            let idle = {
                let st = session.state.lock().await;
                now.duration_since(st.last_activity)
            };
            if idle > SESSION_IDLE {
                tracing::info!(session = %id, "Stopping idle HLS session");
                self.remove(&id).await;
            }
        }
    }

    async fn prune_segments(&self, id: &str, current_segment: usize) {
        let Some(session) = self.find(id).await else {
            return;
        };
        let mut st = session.state.lock().await;
        // Retain only segments behind the *requested* segment. Pruning relative
        // to the encoder's furthest written file deleted the requested segment
        // itself whenever the encoder ran >RETAIN_BEHIND segments ahead, causing
        // an infinite respawn/wait loop.
        let cutoff = current_segment.saturating_sub(RETAIN_BEHIND);
        if cutoff <= st.pruned_before {
            return;
        }
        let from = st.pruned_before;
        let dir = st.dir.clone();
        st.pruned_before = cutoff;
        drop(st);
        for idx in from..cutoff {
            let _ = tokio::fs::remove_file(dir.join(format!("seg-{}.ts", idx))).await;
        }
    }
}

/// Wait until no segment request is in flight (and the player stays quiet for
/// PAUSE_SETTLE) before sending SIGSTOP. Letting ffmpeg finish any segment a
/// request is waiting on avoids the client's HLS loader getting stuck with a
/// blocked request across a long pause.
async fn finish_pause(session: Arc<Session>) {
    loop {
        tokio::time::sleep(PAUSE_SETTLE).await;
        let mut st = session.state.lock().await;
        if st.stopped || !st.pause_requested {
            return;
        }
        if session.pending_requests.load(Ordering::SeqCst) > 0 {
            drop(st);
            let _ = tokio::time::timeout(PAUSE_SETTLE, session.request_done.notified()).await;
            continue;
        }
        #[cfg(unix)]
        if let Some(pid) = st.pid {
            if !st.paused {
                unsafe {
                    libc::kill(pid as i32, libc::SIGSTOP);
                }
                st.paused = true;
            }
        }
        st.pause_requested = false;
        return;
    }
}

fn valid_session_id(id: &str) -> bool {
    (8..=80).contains(&id.len())
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

async fn refresh_exit(st: &mut SessionState) {
    if let Some(process) = st.process.as_ref() {
        match process.inner.try_wait().await {
            Ok(Some(status)) => {
                st.last_exit = Some(status);
                st.process = None;
                st.pid = None;
                st.paused = false;
                st.pause_requested = false;
            }
            Ok(None) => {}
            Err(_) => {
                st.last_exit = None;
                st.process = None;
                st.pid = None;
                st.paused = false;
                st.pause_requested = false;
            }
        }
    }
}

async fn read_complete(st: &SessionState, seg_index: usize) -> Option<Vec<u8>> {
    let path = st.dir.join(format!("seg-{}.ts", seg_index));
    let meta = tokio::fs::metadata(&path).await.ok()?;
    if meta.len() == 0 {
        return None;
    }
    let next = st.dir.join(format!("seg-{}.ts", seg_index + 1));
    let next_exists = tokio::fs::metadata(&next)
        .await
        .map(|m| m.len() > 0)
        .unwrap_or(false);
    let exited_ok = st.last_exit.as_ref().is_some_and(|s| s.success());
    if next_exists || (st.process.is_none() && exited_ok) {
        tokio::fs::read(&path).await.ok()
    } else {
        None
    }
}

async fn spawn_at(
    st: &mut SessionState,
    req: &SegmentRequest,
    clear_all: bool,
    reset_failures: bool,
) -> SessionResult<()> {
    if let Some(process) = st.process.take() {
        process.inner.kill_and_wait().await;
    }
    st.pid = None;
    st.paused = false;
    st.pause_requested = false;
    st.last_exit = None;
    if reset_failures {
        st.failures = 0;
    }
    if clear_all {
        st.force_software = false;
        remove_files_from(&st.dir, 0).await;
    } else {
        remove_files_from(&st.dir, req.seg_index).await;
    }
    st.pruned_before = 0;

    let mut config = req.config.clone();
    if st.force_software {
        config.force_software_encoder("retrying session after hardware failure");
    }
    let pattern = st.dir.join("seg-%d.ts").to_string_lossy().into_owned();
    let segment_duration = req.config.segment_duration;

    let mut process = match HlsEngine::start_hls_segmenter(
        &req.input_path,
        req.start,
        req.audio_stream_index,
        &config,
        &pattern,
        req.seg_index,
        segment_duration,
        Some(&req.registry),
    )
    .await
    {
        Ok(process) => process,
        Err(err) if config.uses_hardware_encoder() => {
            tracing::warn!(error = %err, "Hardware HLS session spawn failed, falling back to software");
            st.force_software = true;
            config.force_software_encoder("hardware spawn failed");
            HlsEngine::start_hls_segmenter(
                &req.input_path,
                req.start,
                req.audio_stream_index,
                &config,
                &pattern,
                req.seg_index,
                segment_duration,
                Some(&req.registry),
            )
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        }
        Err(err) => return Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string())),
    };

    if config.uses_hardware_encoder() {
        let mut startup_failed = false;
        for _ in 0..10 {
            match process.inner.try_wait().await {
                Ok(Some(status)) => {
                    if !status.success() {
                        startup_failed = true;
                    }
                    break;
                }
                Ok(None) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(_) => {
                    startup_failed = true;
                    break;
                }
            }
        }
        if startup_failed {
            tracing::warn!("Hardware HLS session crashed on startup, retrying with software");
            process.inner.kill_and_wait().await;
            st.force_software = true;
            config.force_software_encoder("hardware process crashed on startup");
            remove_files_from(&st.dir, req.seg_index).await;
            process = HlsEngine::start_hls_segmenter(
                &req.input_path,
                req.start,
                req.audio_stream_index,
                &config,
                &pattern,
                req.seg_index,
                segment_duration,
                Some(&req.registry),
            )
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }
    }

    st.pid = process.inner.pid().await;
    st.process = Some(process);
    st.spawned_from = Some(req.seg_index);
    st.audio_stream_index = req.audio_stream_index;
    st.input_path = Some(req.input_path.clone());
    // MyStremio extension: local-file playback sessions have no torrent engine.
    if req.info_hash.is_empty() {
        st.info_hash = None;
        st.file_idx = None;
    } else {
        st.info_hash = Some(req.info_hash.clone());
        st.file_idx = Some(req.file_idx);
    }
    Ok(())
}

fn parse_segment_filename(name: &str) -> Option<usize> {
    name.strip_prefix("seg-")?
        .strip_suffix(".ts")?
        .parse::<usize>()
        .ok()
}

async fn remove_files_from(dir: &Path, from_index: usize) {
    let Ok(mut rd) = tokio::fs::read_dir(dir).await else {
        return;
    };
    while let Ok(Some(entry)) = rd.next_entry().await {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(idx) = parse_segment_filename(&name) {
            if idx >= from_index {
                let _ = tokio::fs::remove_file(entry.path()).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_session(dir: PathBuf) -> Session {
        Session {
            state: Mutex::new(SessionState {
                dir,
                process: None,
                pid: None,
                spawned_from: None,
                audio_stream_index: None,
                input_path: None,
                paused: false,
                pause_requested: false,
                stopped: false,
                force_software: false,
                failures: 0,
                last_requested: None,
                last_exit: None,
                last_activity: Instant::now(),
                pruned_before: 0,
                info_hash: None,
                file_idx: None,
            }),
            pending_requests: AtomicUsize::new(0),
            request_done: Notify::new(),
        }
    }

    #[tokio::test]
    async fn prune_uses_requested_segment_not_encoder_ahead() {
        let id = "test-prune-session";
        let dir = std::env::temp_dir().join(format!("mystremio-prune-test-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        for idx in 0..=140 {
            tokio::fs::write(dir.join(format!("seg-{}.ts", idx)), b"x")
                .await
                .unwrap();
        }
        let manager = HlsSessionManager {
            sessions: Mutex::new(HashMap::new()),
            root: dir.clone(),
        };
        manager
            .sessions
            .lock()
            .await
            .insert(id.to_string(), Arc::new(test_session(dir.clone())));

        // Encoder is 40 segments ahead of playback (seg-140 exists), but the
        // player asks for seg-100: only 0..76 may be pruned, seg-100 must stay.
        manager.prune_segments(id, 100).await;
        assert!(!dir.join("seg-0.ts").exists());
        assert!(!dir.join("seg-75.ts").exists());
        assert!(dir.join("seg-76.ts").exists());
        assert!(dir.join("seg-100.ts").exists());
        assert!(dir.join("seg-140.ts").exists());
        assert_eq!(manager.sessions.lock().await[id].state.lock().await.pruned_before, 76);

        // A backward request below the pruned watermark is not deleted further.
        manager.prune_segments(id, 50).await;
        assert!(dir.join("seg-100.ts").exists());

        // Once playback progresses, older segments are pruned incrementally.
        manager.prune_segments(id, 130).await;
        assert!(!dir.join("seg-100.ts").exists());
        assert!(dir.join("seg-106.ts").exists());
        assert!(dir.join("seg-140.ts").exists());

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn heartbeat_keeps_paused_session_and_resume_reports_missing() {
        let id = "test-heartbeat-session";
        let dir = std::env::temp_dir().join(format!(
            "mystremio-heartbeat-test-{}",
            std::process::id()
        ));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let manager = HlsSessionManager {
            sessions: Mutex::new(HashMap::new()),
            root: dir.clone(),
        };
        let session = Arc::new(test_session(dir.clone()));
        {
            let mut st = session.state.lock().await;
            st.last_activity = Instant::now() - SESSION_IDLE - Duration::from_secs(1);
            st.paused = true;
            st.info_hash = Some("abc".into());
            st.file_idx = Some(2);
        }
        manager
            .sessions
            .lock()
            .await
            .insert(id.to_string(), session);

        assert!(manager.heartbeat(id).await.unwrap());
        assert_eq!(manager.target(id).await, Some(("abc".into(), 2)));
        manager.sweep().await;
        assert!(manager.sessions.lock().await.contains_key(id));

        assert!(manager.resume(id).await.unwrap());
        assert!(!manager.resume("missing-session-id").await.unwrap());
        assert!(!manager.heartbeat("missing-session-id").await.unwrap());

        manager.stop(id).await.unwrap();
        assert!(!manager.resume(id).await.unwrap());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pause_waits_for_pending_request_and_resume_cancels_stop() {
        let id = "test-pause-session";
        let dir = std::env::temp_dir().join(format!(
            "mystremio-pause-test-{}",
            std::process::id()
        ));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let manager = HlsSessionManager {
            sessions: Mutex::new(HashMap::new()),
            root: dir.clone(),
        };
        let session = Arc::new(test_session(dir.clone()));
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        {
            let mut st = session.state.lock().await;
            st.pid = Some(child.id());
        }
        manager
            .sessions
            .lock()
            .await
            .insert(id.to_string(), session.clone());

        // A pending segment request holds off SIGSTOP.
        let pending = PendingRequest::new(&session);
        manager.pause(id).await.unwrap();
        tokio::time::sleep(PAUSE_SETTLE * 3).await;
        {
            let st = session.state.lock().await;
            assert!(st.pause_requested);
            assert!(!st.paused);
        }
        drop(pending);
        tokio::time::sleep(PAUSE_SETTLE * 3).await;
        {
            let st = session.state.lock().await;
            assert!(!st.pause_requested);
            assert!(st.paused);
        }

        // Resume sends SIGCONT again; a subsequent pause request can be
        // cancelled by resume before ffmpeg is stopped.
        assert!(manager.resume(id).await.unwrap());
        let pending = PendingRequest::new(&session);
        manager.pause(id).await.unwrap();
        tokio::time::sleep(PAUSE_SETTLE).await;
        assert!(manager.resume(id).await.unwrap());
        tokio::time::sleep(PAUSE_SETTLE * 3).await;
        {
            let st = session.state.lock().await;
            assert!(!st.pause_requested);
            assert!(!st.paused);
        }
        drop(pending);

        manager.stop(id).await.unwrap();
        let _ = child.kill();
        let _ = child.wait();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
