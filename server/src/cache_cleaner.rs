//! BetterStremio: cache budget trimmer.
//!
//! Stream cache is trimmed to `settings.cacheSize` (bytes; `None` = unlimited,
//! `0` = evict all unpinned inactive entries). Eviction is oldest-first by
//! entry modification timestamp; pinned entries and live/active engines are
//! never evicted, and pinned entries do not count toward the budget.

use crate::state::AppState;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tracing::{debug, error};

pub fn start(state: Arc<AppState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        debug!("Cache trimmer started");
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        loop {
            interval.tick().await;
            let result = crate::routes::cache::trim_cache(&state).await;
            if result.removed > 0 {
                tracing::info!(
                    removed = result.removed,
                    freed_bytes = result.freed_bytes,
                    total_before = result.total_before,
                    total_after = result.total_after,
                    "cache trim complete"
                );
            } else if result.skipped == "trimmed" {
                error!("cache trim found no evictable entries under budget pressure");
            }
        }
    })
}
