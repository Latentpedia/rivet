//! Embedded LadybugDB CSR engine and SQLite-to-LadybugDB sync for Rivet v3 actors.
//!
//! Parallel to `sqlite-embedded`: each Rivet actor's Depot-backed SQLite database is the
//! durable source of truth (OLTP writes, node swaps, reordering). `ladybug-embedded` maintains
//! a 1:1 co-located `.lbdb` columnar CSR projection for fast Cypher querying, synced via:
//! 1. Native `sqlite` extension (`CALL sqlite_sync`) when a local POSIX WAL file is available.
//! 2. Embedded Rust delta applier over [`sync::SqliteSource`] (for Depot VFS / remote SQLite).
//! 3. Full CSR rebuild + atomic `.lbdb` swap on cold start or high churn.

pub mod config;
pub mod pool;
pub mod schema;
pub mod session;
pub mod sync;
pub mod value;

pub use config::LadybugConfig;
pub use pool::LadybugPool;
pub use schema::{
    MappedColumn, MappedNodeTable, MappedRelTable, MappedTable, SqliteType,
    discover_node_label, discover_rel_type,
};
pub use session::{AttachedPartition, QueryResult, Session};
pub use sync::{ChangelogEntry, ChangelogOp, SqliteSource, SqliteSyncState, SyncEngine, SyncMode, SyncStats};
pub use value::{CypherValue, SqliteCell};
