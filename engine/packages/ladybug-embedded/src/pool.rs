//! Bounded blocking worker pool for embedded LadybugDB execution.
//!
//! Parallel to `sqlite-embedded::worker::SqlitePool`: C++ LadybugDB queries and CSR rebuilds
//! are synchronous and potentially CPU-heavy, so they run inside `spawn_blocking` gated by a
//! semaphore to protect Tokio executor threads and bound memory pressure.

use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::Semaphore;

/// Shared concurrency limiter for blocking LadybugDB operations on an envoy host.
#[derive(Clone)]
pub struct LadybugPool {
    permits: Arc<Semaphore>,
    max_workers: usize,
}

impl LadybugPool {
    pub fn new(max_workers: usize) -> Self {
        let max_workers = max_workers.max(1);
        Self {
            permits: Arc::new(Semaphore::new(max_workers)),
            max_workers,
        }
    }

    pub fn max_workers(&self) -> usize {
        self.max_workers
    }

    /// Runs `work` on a blocking thread after acquiring a pool permit.
    pub async fn run<T, F>(&self, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let _permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .context("ladybug worker pool closed")?;
        tokio::task::spawn_blocking(work)
            .await
            .context("ladybug worker task panicked")?
    }
}
