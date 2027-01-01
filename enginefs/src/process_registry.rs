// Extension: deterministic lifecycle for ffmpeg child processes.
//
// Each engine registers every ffmpeg process it spawns (media probes, HLS
// segment transcodes). When the engine is removed, `kill_all` kills every
// registered child — the engine's kill path *notifies* its decoders instead of
// leaving them stalled forever on reads that can never complete (e.g. a probe
// over the loopback stream URL of a torrent whose pieces will never arrive).
// No timeouts, no polling: engine removal is the event.
//
// Lock discipline: never hold a child's Mutex across an `.await` other than
// the terminal `wait()` after the process is already exiting (EOF or kill) —
// that wait returns in milliseconds, so `kill_all` is never blocked
// meaningfully.
use std::collections::HashMap;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use tokio::process::{Child, ChildStdout};
use tokio::sync::Mutex;

pub struct ChildRegistry {
    procs: Mutex<HashMap<u64, Arc<Mutex<Child>>>>,
    next_id: AtomicU64,
}

pub struct TrackedChild {
    id: u64,
    child: Arc<Mutex<Child>>,
    registry: Weak<ChildRegistry>,
    kill_on_drop: bool,
}

impl std::fmt::Debug for TrackedChild {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrackedChild")
            .field("id", &self.id)
            .finish()
    }
}

impl ChildRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            procs: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
        })
    }

    /// Register a freshly spawned child. The returned [`TrackedChild`] is the
    /// handle the caller keeps; dropping it deregisters the child, and kills
    /// it first when `kill_on_drop` is set (segment transcoders keep the old
    /// "kill when the response goes away" semantics; probes complete on their
    /// own and are only deregistered).
    pub async fn track(self: &Arc<Self>, child: Child, kill_on_drop: bool) -> TrackedChild {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let pid = child.id();
        let shared = Arc::new(Mutex::new(child));
        self.procs.lock().await.insert(id, shared.clone());
        tracing::info!(
            id,
            pid = pid.map(|p| p.to_string()).unwrap_or_else(|| "none".into()),
            kill_on_drop,
            "[registry] tracked child"
        );
        TrackedChild {
            id,
            child: shared,
            registry: Arc::downgrade(self),
            kill_on_drop,
        }
    }

    /// Kill every registered child and reap it. Called from the engine's
    /// removal path.
    pub async fn kill_all(&self) {
        let procs: Vec<Arc<Mutex<Child>>> =
            self.procs.lock().await.drain().map(|(_, v)| v).collect();
        tracing::info!("[registry] kill_all: {} child(ren)", procs.len());
        for child in procs {
            let mut guard = child.lock().await;
            let pid = guard.id();
            let killed = guard.start_kill();
            tracing::info!(
                pid = pid.map(|p| p.to_string()).unwrap_or_else(|| "none".into()),
                ok = killed.is_ok(),
                "[registry] kill"
            );
            // Reap promptly so no zombie lingers; the process is already
            // exiting, so this returns almost immediately.
            let _ = guard.wait().await;
        }
    }
}

impl TrackedChild {
    /// OS pid of the child, if it has not been reaped yet.
    pub async fn pid(&self) -> Option<u32> {
        self.child.lock().await.id()
    }

    /// Ask the child to terminate and reap it.
    pub async fn kill_and_wait(&self) {
        let mut guard = self.child.lock().await;
        let _ = guard.start_kill();
        let _ = guard.wait().await;
    }

    /// Take the child's stdout (segment streaming owns the pipe; the registry
    /// never needs it).
    pub async fn stdout_take(&self) -> Option<ChildStdout> {
        self.child.lock().await.stdout.take()
    }

    /// Non-blocking liveness check (startup verification loops).
    pub async fn try_wait(&self) -> std::io::Result<Option<ExitStatus>> {
        let mut guard = self.child.lock().await;
        guard.try_wait()
    }

    /// Terminal wait. Only called once the process is exiting (stderr EOF or
    /// a registry kill), so the lock hold is short.
    pub async fn wait(&self) -> std::io::Result<ExitStatus> {
        let mut guard = self.child.lock().await;
        guard.wait().await
    }
}

impl Drop for TrackedChild {
    fn drop(&mut self) {
        // Best-effort synchronous cleanup: kill on drop for transcoders, and
        // deregister. `try_lock` never blocks the async runtime; if either
        // lock is contended the entry is left for `kill_all`, which drains
        // the whole map — a stale exited child there is harmless.
        if let Ok(mut guard) = self.child.try_lock() {
            if self.kill_on_drop {
                let _ = guard.start_kill();
            }
        } else {
            tracing::debug!(
                "tracked child {} contended at drop; leaving for kill_all",
                self.id
            );
        }
        if let Some(registry) = self.registry.upgrade() {
            if let Ok(mut procs) = registry.procs.try_lock() {
                procs.remove(&self.id);
            }
        }
    }
}
