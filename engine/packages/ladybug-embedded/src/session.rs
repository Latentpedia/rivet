//! Per-partition embedded LadybugDB session owning one `.lbdb` columnar CSR file.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use lbug::{Connection, Database, SystemConfig};
use serde::{Deserialize, Serialize};

use crate::value::{CypherValue, cypher_str_lit};

/// Result of a Cypher query executed against a partition `.lbdb` session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<CypherValue>>,
    pub synced_gen: u64,
}

/// Metadata for a sibling partition `.lbdb` attached on the same envoy host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachedPartition {
    pub alias: String,
    pub path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct GenSidecar {
    synced_gen: u64,
}

/// Returns the path of the tiny JSON sidecar that persists `synced_gen` across warm reopens.
fn sidecar_path(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_os_string();
    name.push(".gen");
    PathBuf::from(name)
}

pub(crate) fn read_gen_sidecar(db_path: &Path) -> u64 {
    std::fs::read_to_string(sidecar_path(db_path))
        .ok()
        .and_then(|s| serde_json::from_str::<GenSidecar>(&s).ok())
        .map_or(0, |s| s.synced_gen)
}

pub(crate) fn write_gen_sidecar(db_path: &Path, synced_gen: u64) -> Result<()> {
    let tmp = {
        let mut name = sidecar_path(db_path).into_os_string();
        name.push(".tmp");
        PathBuf::from(name)
    };
    let payload = serde_json::to_vec(&GenSidecar { synced_gen })?;
    std::fs::write(&tmp, payload)?;
    std::fs::rename(&tmp, sidecar_path(db_path))?;
    Ok(())
}

/// Removes a `.lbdb` file plus its WAL and `.gen` sidecar if present.
pub fn remove_db_files(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let mut wal = db_path.as_os_str().to_os_string();
    wal.push(".wal");
    let _ = std::fs::remove_file(PathBuf::from(wal));
    let _ = std::fs::remove_file(sidecar_path(db_path));
}

/// Owns a single co-located `.lbdb` database handle for one Rivet actor incarnation.
pub struct Session {
    path: Option<PathBuf>,
    db: Database,
    synced_gen: u64,
    query_timeout_ms: u64,
    max_response_bytes: usize,
}

impl Session {
    /// Opens or creates a persistent `.lbdb` file at `path`, restoring `synced_gen` from sidecar.
    pub fn open(path: impl AsRef<Path>, query_timeout_ms: u64, max_response_bytes: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("creating ladybug cache dir {}", parent.display()))?;
            }
        }
        let db = Database::new(&path, SystemConfig::default())
            .with_context(|| format!("opening ladybug database at {}", path.display()))?;
        let synced_gen = read_gen_sidecar(&path);
        Ok(Self {
            path: Some(path),
            db,
            synced_gen,
            query_timeout_ms,
            max_response_bytes,
        })
    }

    /// Opens an ephemeral in-memory LadybugDB instance (useful for unit tests).
    pub fn in_memory(query_timeout_ms: u64, max_response_bytes: usize) -> Result<Self> {
        let db = Database::in_memory(SystemConfig::default())
            .context("opening in-memory ladybug database")?;
        Ok(Self {
            path: None,
            db,
            synced_gen: 0,
            query_timeout_ms,
            max_response_bytes,
        })
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    pub fn synced_gen(&self) -> u64 {
        self.synced_gen
    }

    pub fn set_synced_gen(&mut self, generation: u64) -> Result<()> {
        self.synced_gen = generation;
        if let Some(path) = &self.path {
            write_gen_sidecar(path, generation)?;
        }
        Ok(())
    }

    pub(crate) fn database(&self) -> &Database {
        &self.db
    }

    /// Executes a statement with no return rows (DDL, DML, `CHECKPOINT`, `LOAD EXTENSION`).
    pub fn execute(&self, cypher: &str) -> Result<()> {
        let conn = Connection::new(&self.db)?;
        conn.set_query_timeout(self.query_timeout_ms);
        conn.query(cypher)
            .with_context(|| format!("executing cypher statement: {cypher}"))?;
        Ok(())
    }

    /// Executes a parameterized Cypher query and enforces `max_response_bytes`.
    pub fn query(&self, cypher: &str, params: &[(&str, CypherValue)]) -> Result<QueryResult> {
        self.query_with_attached(cypher, params, &[])
    }

    /// Executes a parameterized Cypher query after optionally attaching co-located sibling `.lbdb`
    /// partitions on the same host (zero-copy cross-partition reads via `ATTACH ... (dbtype ladybug)`).
    pub fn query_with_attached(
        &self,
        cypher: &str,
        params: &[(&str, CypherValue)],
        attached: &[AttachedPartition],
    ) -> Result<QueryResult> {
        let conn = Connection::new(&self.db)?;
        conn.set_query_timeout(self.query_timeout_ms);

        for part in attached {
            let lit = cypher_str_lit(&part.path.display().to_string());
            let attach_sql = format!("ATTACH '{lit}' AS {} (dbtype lbug)", part.alias);
            conn.query(&attach_sql)
                .with_context(|| format!("attaching sibling partition '{}'", part.alias))?;
        }

        let result = (|| -> Result<QueryResult> {
            let mut result = if params.is_empty() {
                conn.query(cypher)?
            } else {
                let mut stmt = conn.prepare(cypher)?;
                let lbug_params: Vec<(&str, lbug::Value)> = params
                    .iter()
                    .map(|(k, v)| (*k, v.to_lbug()))
                    .collect();
                conn.execute(&mut stmt, lbug_params)?
            };
            let columns = result.get_column_names();
            let mut rows = Vec::new();
            let mut approx_bytes = 0usize;
            for tuple in &mut result {
                let tuple = tuple.context("decoding ladybug query row")?;
                let row: Vec<CypherValue> = tuple.iter().map(CypherValue::from_lbug).collect();
                for cell in &row {
                    approx_bytes = approx_bytes.saturating_add(cell.approx_bytes());
                }
                if approx_bytes > self.max_response_bytes {
                    bail!(
                        "cypher response exceeded max_response_bytes ({})",
                        self.max_response_bytes
                    );
                }
                rows.push(row);
            }
            Ok(QueryResult {
                columns,
                rows,
                synced_gen: self.synced_gen,
            })
        })();

        // Always detach sibling aliases so handles aren't pinned across requests.
        for part in attached.iter().rev() {
            let _ = conn.query(&format!("DETACH {}", part.alias));
        }
        result
    }

    /// Flushes WAL into the columnar CSR data files and updates the generation sidecar.
    pub fn checkpoint(&self) -> Result<()> {
        let conn = Connection::new(&self.db)?;
        conn.query("CHECKPOINT")
            .context("checkpointing ladybug database")?;
        if let Some(path) = &self.path {
            write_gen_sidecar(path, self.synced_gen)?;
        }
        Ok(())
    }

    /// Atomically replaces this session's on-disk `.lbdb` with `staged_db_path` built during a
    /// full CSR rebuild, then reopens the handle in place.
    pub fn swap_from_file(&mut self, staged_db_path: &Path, new_gen: u64) -> Result<()> {
        let Some(target) = self.path.clone() else {
            bail!("cannot swap_from_file on an in-memory ladybug session");
        };
        // Drop the existing DB handle before renaming over the file on disk.
        let placeholder = Database::in_memory(SystemConfig::default())?;
        self.db = placeholder;

        remove_db_files(&target);
        std::fs::rename(staged_db_path, &target).with_context(|| {
            format!(
                "renaming staged CSR db {} -> {}",
                staged_db_path.display(),
                target.display()
            )
        })?;
        // Remove any WAL from the staged build if it was already checkpointed.
        let mut staged_wal = staged_db_path.as_os_str().to_os_string();
        staged_wal.push(".wal");
        let _ = std::fs::remove_file(PathBuf::from(staged_wal));

        self.db = Database::new(&target, SystemConfig::default())
            .with_context(|| format!("reopening swapped ladybug database at {}", target.display()))?;
        self.set_synced_gen(new_gen)?;
        Ok(())
    }
}
