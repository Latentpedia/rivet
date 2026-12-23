//! Hybrid SQLite -> LadybugDB CSR sync engine.
//!
//! Combines three strategies:
//! 1. **Native `sqlite` extension (`CALL sqlite_sync`)**: when [`SqliteSource::sqlite_file_path`]
//!    returns a local POSIX WAL SQLite file and the extension loads cleanly.
//! 2. **Embedded Rust delta applier**: reads [`ChangelogEntry`] rows past `synced_gen` and
//!    applies edge deletes -> node upserts/deletes -> edge upserts inside a LadybugDB txn.
//! 3. **Full CSR rebuild + atomic swap**: triggered on cold start, [`SyncMode::ForceRebuild`], or
//!    when `dirty_rows / max(total_rows, 1) > rebuild_churn_threshold`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use lbug::Connection;
use serde::{Deserialize, Serialize};

use crate::config::LadybugConfig;
use crate::schema::{MappedNodeTable, MappedRelTable, MappedTable};
use crate::session::{Session, remove_db_files};
use crate::value::{CypherValue, SqliteCell, cypher_str_lit};

/// Snapshot of a SQLite partition's sync watermark and churn counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqliteSyncState {
    pub write_gen: u64,
    pub dirty_rows: u64,
    pub total_rows: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangelogOp {
    Upsert,
    Delete,
}

/// One row mutation recorded in `__lb_changelog` (used by the embedded delta applier).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangelogEntry {
    pub seq: i64,
    pub generation: u64,
    /// SQLite staging table name (`node_<Label>` or `rel_<Type>`).
    pub table_name: String,
    pub op: ChangelogOp,
    /// Row values ordered to match the mapped table columns (empty for node `Delete`).
    pub row: Vec<SqliteCell>,
    /// Primary key value for node deletes (or `(src_id, dst_id)` for edge deletes).
    pub pk: Option<SqliteCell>,
    pub dst_pk: Option<SqliteCell>,
}

/// Strategy requested for a sync tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    /// Automatically choose native extension, embedded delta, or full CSR rebuild.
    #[default]
    Auto,
    /// Prefer incremental delta apply (falls back to rebuild only if cold/uninitialized).
    Incremental,
    /// Force a clean full CSR rebuild + atomic `.lbdb` swap.
    ForceRebuild,
}

/// Summary returned by [`SyncEngine::sync`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncStats {
    pub tables_synced: u64,
    pub rows_upserted: u64,
    pub rows_deleted: u64,
    pub synced_gen: u64,
    pub rebuilt: bool,
    /// `"noop"`, `"extension"`, `"embedded_delta"`, or `"csr_rebuild"`.
    pub via: String,
}

/// Abstraction over a SQLite partition (local `rusqlite` file or Depot-backed `NativeDatabaseHandle`).
pub trait SqliteSource {
    /// Local POSIX path to a WAL-mode SQLite file, if available (enables `CALL sqlite_sync`).
    fn sqlite_file_path(&self) -> Option<&Path> {
        None
    }

    /// Reads the current `write_gen`, `dirty_rows`, and `total_rows`.
    fn sync_state(&self) -> Result<SqliteSyncState>;

    /// Discovers mapped `node_*` and `rel_*` tables (nodes before rels).
    fn discover_tables(&self) -> Result<Vec<MappedTable>>;

    /// Reads mutations with `gen > since_gen` ordered by `seq ASC`.
    fn read_changelog(&self, since_gen: u64) -> Result<Vec<ChangelogEntry>>;

    /// Reads all rows of `sqlite_table` ordered to match its mapped column list.
    fn read_all_rows(&self, sqlite_table: &str) -> Result<Vec<Vec<SqliteCell>>>;

    /// Optionally compacts applied changelog rows through `through_gen`.
    fn compact_changelog(&self, _through_gen: u64) -> Result<()> {
        Ok(())
    }
}

/// Drives generation-tracked SQLite -> LadybugDB synchronization.
pub struct SyncEngine {
    config: LadybugConfig,
}

impl SyncEngine {
    pub fn new(config: LadybugConfig) -> Self {
        Self { config }
    }

    /// Ensures `session` is caught up to `source`'s current `write_gen`.
    pub fn sync<S: SqliteSource>(
        &self,
        session: &mut Session,
        source: &S,
        mode: SyncMode,
    ) -> Result<SyncStats> {
        let state = source.sync_state()?;
        let synced_gen = session.synced_gen();

        if mode != SyncMode::ForceRebuild && synced_gen >= state.write_gen && synced_gen > 0 {
            return Ok(SyncStats {
                tables_synced: 0,
                rows_upserted: 0,
                rows_deleted: 0,
                synced_gen,
                rebuilt: false,
                via: "noop".into(),
            });
        }

        let churn = state.dirty_rows as f64 / state.total_rows.max(1) as f64;
        let should_rebuild = match mode {
            SyncMode::ForceRebuild => true,
            SyncMode::Incremental => synced_gen == 0,
            SyncMode::Auto => synced_gen == 0 || churn > self.config.rebuild_churn_threshold,
        };

        if should_rebuild {
            return self.full_csr_rebuild(session, source, state.write_gen);
        }

        // Try native C++ `sqlite` extension when a local POSIX WAL file is available.
        if let Some(sqlite_path) = source.sqlite_file_path() {
            if let Ok(stats) = self.try_extension_sync(session, source, sqlite_path, state.write_gen) {
                let _ = source.compact_changelog(state.write_gen);
                return Ok(stats);
            }
        }

        // Default path for Depot VFS / remote SQLite (and fallback when extension unavailable).
        let stats = self.embedded_delta_sync(session, source, synced_gen, state.write_gen)?;
        let _ = source.compact_changelog(state.write_gen);
        Ok(stats)
    }

    /// Attempts `LOAD EXTENSION sqlite`, idempotent table registration, and `CALL sqlite_sync`.
    fn try_extension_sync<S: SqliteSource>(
        &self,
        session: &mut Session,
        source: &S,
        sqlite_path: &Path,
        target_gen: u64,
    ) -> Result<SyncStats> {
        let tables = source.discover_tables()?;
        ensure_schema(session, &tables)?;

        let conn = Connection::new(session.database())?;
        conn.set_query_timeout(self.config.query_timeout_ms);

        if let Some(ext_path) = &self.config.sqlite_extension_path {
            let lit = cypher_str_lit(&ext_path.display().to_string());
            conn.query(&format!("LOAD EXTENSION '{lit}'"))?;
        } else {
            conn.query("LOAD EXTENSION sqlite")?;
        }

        let abs = sqlite_path
            .canonicalize()
            .unwrap_or_else(|_| sqlite_path.to_path_buf());
        let path_lit = cypher_str_lit(&abs.display().to_string());

        for table in &tables {
            match table {
                MappedTable::Node(n) => {
                    let call = format!(
                        "CALL sqlite_register_node('{path_lit}', '{}', '{}', '{}') RETURN *",
                        cypher_str_lit(&n.sqlite_table),
                        cypher_str_lit(&n.label),
                        cypher_str_lit(&n.pk_column),
                    );
                    conn.query(&call)?;
                }
                MappedTable::Rel(r) => {
                    let call = format!(
                        "CALL sqlite_register_edge('{path_lit}', '{}', '{}', '{}', '{}') RETURN *",
                        cypher_str_lit(&r.sqlite_table),
                        cypher_str_lit(&r.rel_type),
                        cypher_str_lit(&r.src_column),
                        cypher_str_lit(&r.dst_column),
                    );
                    conn.query(&call)?;
                }
            }
        }

        let mut res = conn.query(&format!("CALL sqlite_sync('{path_lit}') RETURN *"))?;
        let Some(row) = res.next() else {
            bail!("sqlite_sync returned no row");
        };
        let row = row.context("decoding sqlite_sync row")?;
        let to_u64 = |idx: usize| -> u64 {
            row.get(idx)
                .map(CypherValue::from_lbug)
                .and_then(|v| match v {
                    CypherValue::Int64(n) if n >= 0 => Some(n as u64),
                    _ => None,
                })
                .unwrap_or(0)
        };
        let tables_synced = to_u64(0);
        let rows_upserted = to_u64(1);
        let rows_deleted = to_u64(2);
        drop(res);
        drop(conn);
        session.set_synced_gen(target_gen)?;
        session.checkpoint()?;

        Ok(SyncStats {
            tables_synced,
            rows_upserted,
            rows_deleted,
            synced_gen: target_gen,
            rebuilt: false,
            via: "extension".into(),
        })
    }

    /// Embedded delta applier: applies edge deletes -> node upserts/deletes -> edge upserts.
    fn embedded_delta_sync<S: SqliteSource>(
        &self,
        session: &mut Session,
        source: &S,
        since_gen: u64,
        target_gen: u64,
    ) -> Result<SyncStats> {
        let tables = source.discover_tables()?;
        ensure_schema(session, &tables)?;

        let entries = source.read_changelog(since_gen)?;
        let (nodes, rels) = index_tables(&tables);
        let mut rows_upserted = 0u64;
        let mut rows_deleted = 0u64;
        let mut tables_touched = std::collections::HashSet::new();

        let conn = Connection::new(session.database())?;
        conn.set_query_timeout(self.config.query_timeout_ms);
        conn.query("BEGIN TRANSACTION")?;

        let apply_result: Result<()> = (|| {
            // Pass 1: edge deletes (safe before node deletes).
            for entry in &entries {
                if entry.op == ChangelogOp::Delete {
                    if let Some(rel) = rels.get(entry.table_name.as_str()) {
                        let (Some(src), Some(dst)) = (&entry.pk, &entry.dst_pk) else {
                            continue;
                        };
                        delete_rel(&conn, rel, src, dst)?;
                        rows_deleted += 1;
                        tables_touched.insert(entry.table_name.as_str());
                    }
                }
            }
            // Pass 2: node upserts and deletes.
            for entry in &entries {
                if let Some(node) = nodes.get(entry.table_name.as_str()) {
                    match entry.op {
                        ChangelogOp::Upsert => {
                            upsert_node(&conn, node, &entry.row)?;
                            rows_upserted += 1;
                        }
                        ChangelogOp::Delete => {
                            if let Some(pk) = &entry.pk {
                                delete_node(&conn, node, pk)?;
                                rows_deleted += 1;
                            }
                        }
                    }
                    tables_touched.insert(entry.table_name.as_str());
                }
            }
            // Pass 3: edge upserts (all referenced nodes are now present).
            for entry in &entries {
                if entry.op == ChangelogOp::Upsert {
                    if let Some(rel) = rels.get(entry.table_name.as_str()) {
                        upsert_rel(&conn, rel, &entry.row)?;
                        rows_upserted += 1;
                        tables_touched.insert(entry.table_name.as_str());
                    }
                }
            }
            Ok(())
        })();

        match apply_result {
            Ok(()) => conn.query("COMMIT")?,
            Err(err) => {
                let _ = conn.query("ROLLBACK");
                return Err(err);
            }
        };
        drop(conn);

        session.set_synced_gen(target_gen)?;
        session.checkpoint()?;

        Ok(SyncStats {
            tables_synced: tables_touched.len() as u64,
            rows_upserted,
            rows_deleted,
            synced_gen: target_gen,
            rebuilt: false,
            via: "embedded_delta".into(),
        })
    }

    /// Rebuilds the entire `.lbdb` CSR store from SQLite tables (nodes before rels).
    /// For persistent sessions, writes to `<path>.tmp`, checkpoints, and atomically swaps.
    fn full_csr_rebuild<S: SqliteSource>(
        &self,
        session: &mut Session,
        source: &S,
        target_gen: u64,
    ) -> Result<SyncStats> {
        let tables = source.discover_tables()?;
        let mut rows_upserted = 0u64;

        let staged_path: Option<PathBuf> = session.path().map(|p| {
            let mut tmp = p.as_os_str().to_os_string();
            tmp.push(".rebuild.tmp");
            PathBuf::from(tmp)
        });

        let mut target_session = if let Some(tmp) = &staged_path {
            remove_db_files(tmp);
            Session::open(tmp, self.config.query_timeout_ms, self.config.max_response_bytes)?
        } else {
            Session::in_memory(self.config.query_timeout_ms, self.config.max_response_bytes)?
        };

        ensure_schema(&target_session, &tables)?;
        {
            let conn = Connection::new(target_session.database())?;
            conn.set_query_timeout(self.config.query_timeout_ms);
            conn.query("BEGIN TRANSACTION")?;
            let load_result: Result<()> = (|| {
                for table in &tables {
                    if let MappedTable::Node(node) = table {
                        for row in source.read_all_rows(&node.sqlite_table)? {
                            upsert_node(&conn, node, &row)?;
                            rows_upserted += 1;
                        }
                    }
                }
                for table in &tables {
                    if let MappedTable::Rel(rel) = table {
                        for row in source.read_all_rows(&rel.sqlite_table)? {
                            upsert_rel(&conn, rel, &row)?;
                            rows_upserted += 1;
                        }
                    }
                }
                Ok(())
            })();
            match load_result {
                Ok(()) => conn.query("COMMIT")?,
                Err(err) => {
                    let _ = conn.query("ROLLBACK");
                    drop(conn);
                    drop(target_session);
                    if let Some(tmp) = &staged_path {
                        remove_db_files(tmp);
                    }
                    return Err(err);
                }
            };
        }

        target_session.set_synced_gen(target_gen)?;
        target_session.checkpoint()?;

        if let Some(tmp) = staged_path {
            // Release staging handle before renaming over the live `.lbdb`.
            drop(target_session);
            session.swap_from_file(&tmp, target_gen)?;
        } else {
            *session = target_session;
        }

        Ok(SyncStats {
            tables_synced: tables.len() as u64,
            rows_upserted,
            rows_deleted: 0,
            synced_gen: target_gen,
            rebuilt: true,
            via: "csr_rebuild".into(),
        })
    }
}

fn index_tables(
    tables: &[MappedTable],
) -> (
    HashMap<&str, &MappedNodeTable>,
    HashMap<&str, &MappedRelTable>,
) {
    let mut nodes = HashMap::new();
    let mut rels = HashMap::new();
    for table in tables {
        match table {
            MappedTable::Node(n) => {
                nodes.insert(n.sqlite_table.as_str(), n);
            }
            MappedTable::Rel(r) => {
                rels.insert(r.sqlite_table.as_str(), r);
            }
        }
    }
    (nodes, rels)
}

fn ensure_schema(session: &Session, tables: &[MappedTable]) -> Result<()> {
    for table in tables {
        if let MappedTable::Node(node) = table {
            session.execute(&node.create_ddl())?;
        }
    }
    for table in tables {
        if let MappedTable::Rel(rel) = table {
            session.execute(&rel.create_ddl())?;
        }
    }
    Ok(())
}

fn upsert_node(conn: &Connection<'_>, node: &MappedNodeTable, row: &[SqliteCell]) -> Result<()> {
    let pk_idx = node
        .columns
        .iter()
        .position(|c| c.name == node.pk_column)
        .with_context(|| format!("pk column '{}' not found in {}", node.pk_column, node.label))?;
    let mut set_clauses = Vec::new();
    let mut params: Vec<(String, lbug::Value)> = Vec::with_capacity(node.columns.len());
    for (idx, col) in node.columns.iter().enumerate() {
        let param_name = format!("p_{idx}");
        let val = row
            .get(idx)
            .map(SqliteCell::to_cypher_value)
            .unwrap_or(CypherValue::Null);
        if idx != pk_idx {
            set_clauses.push(format!("n.{} = ${param_name}", col.name));
        }
        params.push((param_name, val.to_lbug()));
    }
    let query = if set_clauses.is_empty() {
        format!("MERGE (n:{} {{{}: $p_{pk_idx}}})", node.label, node.pk_column)
    } else {
        format!(
            "MERGE (n:{} {{{}: $p_{pk_idx}}}) SET {}",
            node.label,
            node.pk_column,
            set_clauses.join(", ")
        )
    };
    let mut stmt = conn.prepare(&query)?;
    let borrowed: Vec<(&str, lbug::Value)> = params
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    conn.execute(&mut stmt, borrowed)?;
    Ok(())
}

fn delete_node(conn: &Connection<'_>, node: &MappedNodeTable, pk: &SqliteCell) -> Result<()> {
    let query = format!(
        "MATCH (n:{}) WHERE n.{} = $pk DETACH DELETE n",
        node.label, node.pk_column
    );
    let mut stmt = conn.prepare(&query)?;
    conn.execute(&mut stmt, vec![("pk", pk.to_cypher_value().to_lbug())])?;
    Ok(())
}

fn upsert_rel(conn: &Connection<'_>, rel: &MappedRelTable, row: &[SqliteCell]) -> Result<()> {
    // Expected row ordering: [src_id, dst_id, prop_0, prop_1, ...].
    let src = row
        .first()
        .map(SqliteCell::to_cypher_value)
        .unwrap_or(CypherValue::Null);
    let dst = row
        .get(1)
        .map(SqliteCell::to_cypher_value)
        .unwrap_or(CypherValue::Null);

    let mut params: Vec<(String, lbug::Value)> = vec![
        ("src".into(), src.to_lbug()),
        ("dst".into(), dst.to_lbug()),
    ];
    let mut props_set = Vec::new();
    for (idx, prop) in rel.properties.iter().enumerate() {
        let param_name = format!("p_{idx}");
        let val = row
            .get(idx + 2)
            .map(SqliteCell::to_cypher_value)
            .unwrap_or(CypherValue::Null);
        props_set.push(format!("{}: ${param_name}", prop.name));
        params.push((param_name, val.to_lbug()));
    }
    let rel_props = if props_set.is_empty() {
        String::new()
    } else {
        format!(" {{{}}}", props_set.join(", "))
    };
    let query = format!(
        "MATCH (a:{}), (b:{}) WHERE a.id = $src AND b.id = $dst CREATE (a)-[:{}{}]->(b)",
        rel.src_label, rel.dst_label, rel.rel_type, rel_props
    );
    let mut stmt = conn.prepare(&query)?;
    let borrowed: Vec<(&str, lbug::Value)> = params
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    conn.execute(&mut stmt, borrowed)?;
    Ok(())
}

fn delete_rel(
    conn: &Connection<'_>,
    rel: &MappedRelTable,
    src: &SqliteCell,
    dst: &SqliteCell,
) -> Result<()> {
    let query = format!(
        "MATCH (a:{})-[r:{}]->(b:{}) WHERE a.id = $src AND b.id = $dst DELETE r",
        rel.src_label, rel.rel_type, rel.dst_label
    );
    let mut stmt = conn.prepare(&query)?;
    conn.execute(
        &mut stmt,
        vec![
            ("src", src.to_cypher_value().to_lbug()),
            ("dst", dst.to_cypher_value().to_lbug()),
        ],
    )?;
    Ok(())
}
