//! Configuration for embedded LadybugDB sessions and sync policies.

use std::path::PathBuf;

/// Runtime and sync settings for co-located actor `.lbdb` CSR caches.
#[derive(Debug, Clone)]
pub struct LadybugConfig {
    /// Directory where per-actor `<actor_id>/<create_unix_ms>.lbdb` files live.
    pub cache_dir: PathBuf,
    /// Maximum concurrent blocking LadybugDB worker tasks per process.
    pub worker_threads: usize,
    /// Maximum logical bytes returned by a single Cypher query response.
    pub max_response_bytes: usize,
    /// Per-query execution timeout passed to `CALL timeout = <ms>`.
    pub query_timeout_ms: u64,
    /// Fraction of `dirty_rows / max(total_rows, 1)` above which incremental sync
    /// promotes to a full CSR rebuild + atomic `.lbdb` swap.
    pub rebuild_churn_threshold: f64,
    /// Optional local path to a `libsqlite.lbug_extension` binary.
    pub sqlite_extension_path: Option<PathBuf>,
}

impl Default for LadybugConfig {
    fn default() -> Self {
        Self {
            cache_dir: std::env::temp_dir().join("rivet-ladybug-cache"),
            worker_threads: 2,
            max_response_bytes: 16 * 1024 * 1024,
            query_timeout_ms: 30_000,
            rebuild_churn_threshold: 0.30,
            sqlite_extension_path: None,
        }
    }
}

impl LadybugConfig {
    /// Deterministic path for one actor incarnation's 1:1 `.lbdb` file.
    pub fn partition_path(&self, actor_id: &str, create_unix_ms: i64) -> PathBuf {
        self.cache_dir
            .join(actor_id)
            .join(format!("{create_unix_ms}.lbdb"))
    }
}
