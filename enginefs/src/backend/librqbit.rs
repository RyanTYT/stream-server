use crate::backend::{
    BackendFileInfo, BackendMemoryDiagnostics, EngineStats, FileStreamTrait, Growler, PeerSearch,
    PieceReadiness, StatsFile, StatsOptions, SwarmCap, TorrentBackend, TorrentHandle,
    TorrentSource,
};
use anyhow::{Context, Result};
use librqbit::{ManagedTorrent, Session};
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

pub struct LibrqbitBackend {
    pub session: Arc<Session>,
    /// Extension: per-peer timeouts derived from the Stremio speed profile;
    /// rqbit only reads peer_opts when a torrent is spawned, so the engine
    /// layer updates this slot and `add_torrent` merges it in.
    pub peer_opts: Arc<std::sync::Mutex<Option<librqbit::PeerConnectionOptions>>>,
}

/// Privacy settings that can only take effect when the rqbit session is
/// constructed (DHT on/off, SOCKS proxy). The engine layer persists this next
/// to the download dir; `new` applies it at session start.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct RqbitSessionPrivacy {
    pub disable_dht: bool,
    pub socks_proxy_url: Option<String>,
}

impl LibrqbitBackend {
    pub async fn new(download_dir: PathBuf) -> Result<(Self, HashMap<String, LibrqbitHandle>)> {
        tokio::fs::create_dir_all(&download_dir).await?;
        debug!(path = ?download_dir, "Storing downloads");

        // Extension: allow a second instance (dev + prod side by
        // side) to avoid clashing on the fixed 42000..42010 listen range.
        let listen_port_range = std::env::var("STREAM_SERVER_LISTEN_PORT_START")
            .ok()
            .and_then(|s| s.parse::<u16>().ok())
            .map(|start| start..(start + 10))
            .unwrap_or(42000..42010);
        // Extension: settings that were stored by a previous run (privacy
        // config lives in .rqbit-privacy.json next to the downloads).
        let stored_privacy: Option<RqbitSessionPrivacy> =
            match tokio::fs::read(download_dir.join(".rqbit-privacy.json")).await {
                Ok(bytes) => serde_json::from_slice(&bytes).ok(),
                Err(_) => None,
            };
        // Extension: build session opts via a closure so the
        // DHT-failure fallback below can rebuild them without cloning.
        let persistence_dir = download_dir.clone();
        let make_session_opts = move |dht_persistence: bool| {
            let mut opts = librqbit::SessionOptions {
                listen_port_range: Some(listen_port_range.clone()),
                enable_upnp_port_forwarding: true,
                disable_dht_persistence: !dht_persistence,
                persistence: Some(librqbit::SessionPersistenceConfig::Json {
                    folder: Some(persistence_dir.clone()),
                }),
                peer_opts: Some(librqbit::PeerConnectionOptions {
                    connect_timeout: Some(Duration::from_secs(10)),
                    read_write_timeout: Some(Duration::from_secs(30)),
                    ..Default::default()
                }),
                ..Default::default()
            };
            if let Some(privacy) = &stored_privacy {
                opts.disable_dht = privacy.disable_dht;
                opts.socks_proxy_url = privacy.socks_proxy_url.clone();
            }
            opts
        };

        // Extension: the persistent-DHT state file is shared by
        // every rqbit process on the machine (Stremio 2, our dev instance) —
        // when another instance holds it, session init used to hard-crash the
        // server. Retry once without DHT persistence instead; DHT itself still
        // runs, only the cached routing state is skipped.
        let session = match Session::new_with_opts(download_dir.clone(), make_session_opts(true))
            .await
        {
            Ok(s) => s,
            Err(dht_err) => {
                warn!(error = ?dht_err, "session init failed (likely persistent-DHT file held by another instance) — retrying without DHT persistence");
                Session::new_with_opts(download_dir.clone(), make_session_opts(false))
                    .await
                    .context("session init failed with and without DHT persistence")?
            }
        };
        // Restore from session
        let mut restored_handles = session.with_torrents(|iter| {
            let mut map = HashMap::new();
            for (_id, handle) in iter {
                let info_hash = handle.info_hash().as_string();
                map.insert(
                    info_hash.clone(),
                    LibrqbitHandle {
                        handle: handle.clone(),
                        info_hash,
                        session: Some(session.clone()),
                    },
                );
            }
            map
        });

        // Restore from .cache directory
        let cache_dir = download_dir.join(".cache");
        if let Ok(mut entries) = tokio::fs::read_dir(&cache_dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let path = entry.path();
                if path.extension().is_some_and(|ext| ext == "torrent") {
                    if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                        let info_hash = stem.to_string();
                        if !restored_handles.contains_key(&info_hash) {
                            if let Ok(bytes) = tokio::fs::read(&path).await {
                                let bytes = bytes::Bytes::from(bytes);
                                let add_torrent = librqbit::AddTorrent::from_bytes(bytes);
                                match session.add_torrent(add_torrent, None).await {
                                    Ok(response) => {
                                        if let librqbit::AddTorrentResponse::Added(_, handle)
                                        | librqbit::AddTorrentResponse::AlreadyManaged(
                                            _,
                                            handle,
                                        ) = response
                                        {
                                            restored_handles.insert(
                                                info_hash.clone(),
                                                LibrqbitHandle {
                                                    handle,
                                                    info_hash,
                                                    session: Some(session.clone()),
                                                },
                                            );
                                        }
                                    }
                                    Err(e) => warn!(error = %e, "Failed to add torrent from cache"),
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok((
            Self {
                session,
                peer_opts: Arc::new(std::sync::Mutex::new(None)),
            },
            restored_handles,
        ))
    }
}

pub struct LibrqbitHandle {
    pub handle: Arc<ManagedTorrent>,
    pub info_hash: String,
    /// Session that owns this torrent -- needed for explicit pause/resume.
    pub session: Option<Arc<Session>>,
}

#[async_trait::async_trait]
impl TorrentBackend for LibrqbitBackend {
    type Handle = LibrqbitHandle;

    async fn add_torrent(
        &self,
        source: TorrentSource,
        trackers: Vec<String>,
    ) -> Result<Self::Handle> {
        let add_torrent = match source {
            TorrentSource::Url(url) => librqbit::AddTorrent::Url(url.into()),
            TorrentSource::Bytes(bytes) => {
                librqbit::AddTorrent::from_bytes(bytes::Bytes::from(bytes))
            }
        };
        // Extension: per-peer timeouts from the Stremio speed profile
        // (handshake/request timeouts), if one is set. Read the slot before
        // awaiting so no MutexGuard crosses an await point.
        let spawn_peer_opts =
            self.peer_opts
                .lock()
                .unwrap()
                .as_ref()
                .map(|o| librqbit::PeerConnectionOptions {
                    connect_timeout: o.connect_timeout,
                    read_write_timeout: o.read_write_timeout,
                    ..Default::default()
                });
        let response = self
            .session
            .add_torrent(
                add_torrent,
                Some(librqbit::AddTorrentOptions {
                    overwrite: true,
                    trackers: Some(trackers),
                    peer_opts: spawn_peer_opts,
                    ..Default::default()
                }),
            )
            .await
            .context("Failed to add torrent to librqbit")?;

        let (_id, handle) = match response {
            librqbit::AddTorrentResponse::Added(id, handle)
            | librqbit::AddTorrentResponse::AlreadyManaged(id, handle) => (id, handle),
            _ => return Err(anyhow::anyhow!("Unexpected response from librqbit")),
        };

        Ok(LibrqbitHandle {
            handle,
            info_hash: "".to_string(), // Will be updated by Engine
            session: Some(self.session.clone()),
        })
    }

    async fn get_torrent(&self, info_hash: &str) -> Option<Self::Handle> {
        self.session.with_torrents(|torrents| {
            torrents
                .map(|(_, torrent)| torrent.clone())
                .find(|torrent| {
                    torrent
                        .info_hash()
                        .as_string()
                        .eq_ignore_ascii_case(info_hash)
                })
                .map(|handle| LibrqbitHandle {
                    session: Some(self.session.clone()),
                    handle,
                    info_hash: info_hash.to_lowercase(),
                })
        })
    }

    /// Extension: delete_files passthrough (see Backend trait).
    fn set_peer_spawn_opts(&self, connect_timeout_ms: u64, read_write_timeout_ms: u64) {
        // rqbit only reads peer_opts when a torrent is spawned; stash the
        // timeouts so every future `add_torrent` picks them up.
        *self.peer_opts.lock().unwrap() = Some(librqbit::PeerConnectionOptions {
            connect_timeout: Some(Duration::from_millis(connect_timeout_ms)),
            read_write_timeout: Some(Duration::from_millis(read_write_timeout_ms)),
            ..Default::default()
        });
    }

    async fn remove_torrent(&self, info_hash: &str, delete_files: bool) -> Result<()> {
        let id = librqbit_core::Id20::from_str(info_hash)
            .with_context(|| format!("Invalid info hash for removal: {info_hash}"))?;
        self.session
            .delete(librqbit::api::TorrentIdOrHash::Hash(id), delete_files)
            .await
            .with_context(|| format!("librqbit: failed to remove torrent {info_hash}"))
    }

    async fn list_torrents(&self) -> Vec<String> {
        self.session.with_torrents(|torrents| {
            torrents
                .map(|(_, torrent)| torrent.info_hash().as_string())
                .collect()
        })
    }

    async fn memory_diagnostics(&self) -> BackendMemoryDiagnostics {
        BackendMemoryDiagnostics::default()
    }
}

#[async_trait::async_trait]
impl TorrentHandle for LibrqbitHandle {
    fn info_hash(&self) -> String {
        self.handle.info_hash().as_string()
    }

    fn name(&self) -> Option<String> {
        self.handle
            .metadata
            .load_full()
            .and_then(|m| m.info.name.as_ref().map(|n| n.to_string()))
    }

    async fn stats(&self) -> EngineStats {
        let stats = self.handle.stats();
        let (download_speed, upload_speed) = if let Some(ref live) = stats.live {
            (
                live.download_speed.mbps * 1_048_576.0 / 8.0,
                live.upload_speed.mbps * 1_048_576.0 / 8.0,
            )
        } else {
            (0.0, 0.0)
        };

        let (downloaded, uploaded) = if let Some(ref live) = stats.live {
            (live.snapshot.fetched_bytes, live.snapshot.uploaded_bytes)
        } else {
            (0, 0)
        };

        let peers = stats
            .live
            .as_ref()
            .map(|l| l.snapshot.peer_stats.live as u64)
            .unwrap_or(0);

        let mut files = Vec::new();
        let mut total_size = 0u64;
        let mut offset = 0u64;
        // Per-file have-bytes straight from librqbit's chunk tracker (the
        // vendored librqbit patch makes `with_chunk_tracker` public).
        let have_bytes: Vec<u64> = self
            .handle
            .with_chunk_tracker(|ct| ct.per_file_have_bytes().to_vec())
            .unwrap_or_default();
        if let Some(m) = self.handle.metadata.load_full() {
            if let Ok(iter) = m.info.iter_file_details() {
                for (file_id, f) in iter.enumerate() {
                    let filename = f.filename.to_string().unwrap_or_default();
                    let have = have_bytes.get(file_id).copied().unwrap_or(0).min(f.len);
                    files.push(StatsFile {
                        name: filename.clone(),
                        path: filename,
                        length: f.len,
                        offset,
                        downloaded: have,
                        progress: if f.len > 0 {
                            (have as f64 / f.len as f64).min(1.0)
                        } else {
                            0.0
                        },
                    });
                    total_size += f.len;
                    offset += f.len;
                }
            }
        }

        EngineStats {
            name: self.name().unwrap_or_else(|| "Unknown".to_string()),
            info_hash: self.info_hash(),
            files,
            sources: vec![],
            opts: StatsOptions {
                dht: true,
                tracker: true,
                path: "".to_string(),
                growler: Growler {
                    flood: 0,
                    pulse: None,
                },
                peer_search: PeerSearch {
                    max: 100,
                    min: 10,
                    sources: vec![],
                },
                swarm_cap: SwarmCap {
                    max_speed: None,
                    min_peers: None,
                },
                connections: None,
                handshake_timeout: None,
                timeout: None,
                r#virtual: false,
            },
            download_speed,
            upload_speed,
            downloaded,
            uploaded,
            peers,
            unchoked: peers,
            queued: 0,
            unique: peers,
            connection_tries: 0,
            peer_search_running: true,
            stream_len: total_size,
            stream_name: "".to_string(),
            stream_progress: if total_size > 0 {
                downloaded as f64 / total_size as f64
            } else {
                0.0
            },
            swarm_connections: peers,
            swarm_paused: self.handle.is_paused(),
            swarm_size: peers,
            is_finished: total_size > 0 && downloaded >= total_size,
            has_metadata: total_size > 0,
        }
    }

    async fn add_trackers(&self, _trackers: Vec<String>) -> Result<()> {
        Ok(())
    }

    async fn pause_torrent(&self) -> Result<()> {
        if let Some(session) = &self.session {
            session
                .pause(&self.handle)
                .await
                .context("Failed to pause torrent")
        } else {
            anyhow::bail!("No session attached to handle")
        }
    }

    async fn resume_torrent(&self) -> Result<()> {
        if let Some(session) = &self.session {
            // BetterStremio fix: callers resume the torrent before every stream
            // request. If it's already live there is nothing to do; calling
            // unpause/start anyway only produced "torrent is already live" errors.
            if self
                .handle
                .with_state(|s| matches!(s, librqbit::ManagedTorrentState::Live(_)))
            {
                return Ok(());
            }
            session
                .unpause(&self.handle)
                .await
                .context("Failed to resume torrent")
        } else {
            anyhow::bail!("No session attached to handle")
        }
    }

    async fn get_file_reader(
        &self,
        file_idx: usize,
        _start_offset: u64,
        _priority: u8,
        _bitrate: Option<u64>,
        _intent: crate::backend::priorities::PlaybackIntent,
    ) -> Result<Box<dyn FileStreamTrait>> {
        let stream = self
            .handle
            .clone()
            .stream(file_idx)
            .context("Failed to stream from librqbit")?;
        Ok(Box::new(stream))
    }

    async fn get_files(&self) -> Vec<BackendFileInfo> {
        let mut files = Vec::new();
        if let Some(m) = self.handle.metadata.load_full() {
            if let Ok(iter) = m.info.iter_file_details() {
                for f in iter {
                    files.push(BackendFileInfo {
                        name: f.filename.to_string().unwrap_or_default(),
                        length: f.len,
                    });
                }
            }
        }
        files
    }

    async fn get_file_path(&self, _file_idx: usize) -> Option<String> {
        // librqbit doesn't expose local file paths easily
        // Return None to fall back to HTTP URL probing
        None
    }

    async fn prepare_file_for_streaming(&self, _file_idx: usize) -> Result<()> {
        Ok(())
    }

    async fn keep_file_downloading(&self, _file_idx: usize) -> Result<()> {
        Ok(())
    }

    async fn clear_file_streaming(&self, _file_idx: usize) -> Result<()> {
        Ok(())
    }

    async fn wait_for_piece_ready(
        &self,
        _file_idx: usize,
        _offset: u64,
        _timeout: Duration,
        _intent: crate::backend::priorities::PlaybackIntent,
    ) -> Result<PieceReadiness> {
        Ok(PieceReadiness {
            ready: true,
            piece: -1,
            ready_pieces: 1,
            target_pieces: 1,
            elapsed_ms: 0,
            peers: 0,
            download_rate: 0,
            reason: "librqbit-reader".to_string(),
        })
    }
}

impl Clone for LibrqbitHandle {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            info_hash: self.info_hash.clone(),
            session: self.session.clone(),
        }
    }
}
