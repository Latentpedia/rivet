use std::path::Path;

use anyhow::Result;
use ladybug_embedded::{
    ChangelogEntry, ChangelogOp, CypherValue, LadybugConfig, MappedColumn, MappedNodeTable,
    MappedRelTable, MappedTable, Session, SqliteCell, SqliteSource, SqliteSyncState, SqliteType,
    SyncEngine, SyncMode, session::AttachedPartition,
};
use rusqlite::{Connection as SqliteConn, params};

struct LocalSqliteGraph {
    conn: SqliteConn,
    path: Option<std::path::PathBuf>,
}

impl LocalSqliteGraph {
    fn open(path: &Path) -> Result<Self> {
        let conn = SqliteConn::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS node_Vertex (
                 id INTEGER PRIMARY KEY,
                 cluster INTEGER NOT NULL,
                 label TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rel_Edge (
                 src_id INTEGER NOT NULL,
                 dst_id INTEGER NOT NULL,
                 weight REAL NOT NULL
             );
             CREATE TABLE IF NOT EXISTS __lb_sync_state (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 write_gen INTEGER NOT NULL,
                 dirty_rows INTEGER NOT NULL
             );
             INSERT OR IGNORE INTO __lb_sync_state (id, write_gen, dirty_rows) VALUES (1, 0, 0);
             CREATE TABLE IF NOT EXISTS __lb_changelog (
                 seq INTEGER PRIMARY KEY AUTOINCREMENT,
                 gen INTEGER NOT NULL,
                 table_name TEXT NOT NULL,
                 op TEXT NOT NULL,
                 pk INTEGER,
                 dst_pk INTEGER,
                 payload_json TEXT NOT NULL
             );",
        )?;
        Ok(Self {
            conn,
            path: Some(path.to_path_buf()),
        })
    }

    fn bump_gen(&self, dirty_delta: u64) -> Result<u64> {
        self.conn.execute(
            "UPDATE __lb_sync_state SET write_gen = write_gen + 1, dirty_rows = dirty_rows + ?1 WHERE id = 1",
            params![dirty_delta as i64],
        )?;
        let generation: u64 = self
            .conn
            .query_row("SELECT write_gen FROM __lb_sync_state WHERE id = 1", [], |r| r.get(0))?;
        Ok(generation)
    }

    fn reset_dirty(&self) -> Result<()> {
        self.conn
            .execute("UPDATE __lb_sync_state SET dirty_rows = 0 WHERE id = 1", [])?;
        Ok(())
    }

    fn upsert_vertex(&self, id: i64, cluster: i64, label: &str) -> Result<u64> {
        self.conn.execute(
            "INSERT INTO node_Vertex (id, cluster, label) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET cluster = excluded.cluster, label = excluded.label",
            params![id, cluster, label],
        )?;
        let generation = self.bump_gen(1)?;
        let payload = serde_json::to_string(&vec![
            SqliteCell::Integer(id),
            SqliteCell::Integer(cluster),
            SqliteCell::Text(label.to_string()),
        ])?;
        self.conn.execute(
            "INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json)
             VALUES (?1, 'node_Vertex', 'upsert', ?2, NULL, ?3)",
            params![generation as i64, id, payload],
        )?;
        Ok(generation)
    }

    fn add_edge(&self, src: i64, dst: i64, weight: f64) -> Result<u64> {
        self.conn.execute(
            "INSERT INTO rel_Edge (src_id, dst_id, weight) VALUES (?1, ?2, ?3)",
            params![src, dst, weight],
        )?;
        let generation = self.bump_gen(1)?;
        let payload = serde_json::to_string(&vec![
            SqliteCell::Integer(src),
            SqliteCell::Integer(dst),
            SqliteCell::Real(weight),
        ])?;
        self.conn.execute(
            "INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json)
             VALUES (?1, 'rel_Edge', 'upsert', ?2, ?3, ?4)",
            params![generation as i64, src, dst, payload],
        )?;
        Ok(generation)
    }

    fn delete_edge(&self, src: i64, dst: i64) -> Result<u64> {
        self.conn.execute(
            "DELETE FROM rel_Edge WHERE src_id = ?1 AND dst_id = ?2",
            params![src, dst],
        )?;
        let generation = self.bump_gen(1)?;
        self.conn.execute(
            "INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json)
             VALUES (?1, 'rel_Edge', 'delete', ?2, ?3, '[]')",
            params![generation as i64, src, dst],
        )?;
        Ok(generation)
    }
}

impl SqliteSource for LocalSqliteGraph {
    fn sqlite_file_path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    fn sync_state(&self) -> Result<SqliteSyncState> {
        let (write_gen, dirty_rows): (u64, u64) = self.conn.query_row(
            "SELECT write_gen, dirty_rows FROM __lb_sync_state WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let vertices: u64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM node_Vertex", [], |r| r.get(0))?;
        let edges: u64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM rel_Edge", [], |r| r.get(0))?;
        Ok(SqliteSyncState {
            write_gen,
            dirty_rows,
            total_rows: vertices + edges,
        })
    }

    fn discover_tables(&self) -> Result<Vec<MappedTable>> {
        Ok(vec![
            MappedTable::Node(MappedNodeTable {
                sqlite_table: "node_Vertex".into(),
                label: "Vertex".into(),
                pk_column: "id".into(),
                columns: vec![
                    MappedColumn {
                        name: "id".into(),
                        sqlite_type: SqliteType::Integer,
                        is_pk: true,
                    },
                    MappedColumn {
                        name: "cluster".into(),
                        sqlite_type: SqliteType::Integer,
                        is_pk: false,
                    },
                    MappedColumn {
                        name: "label".into(),
                        sqlite_type: SqliteType::Text,
                        is_pk: false,
                    },
                ],
            }),
            MappedTable::Rel(MappedRelTable {
                sqlite_table: "rel_Edge".into(),
                rel_type: "Edge".into(),
                src_label: "Vertex".into(),
                dst_label: "Vertex".into(),
                src_column: "src_id".into(),
                dst_column: "dst_id".into(),
                properties: vec![MappedColumn {
                    name: "weight".into(),
                    sqlite_type: SqliteType::Real,
                    is_pk: false,
                }],
            }),
        ])
    }

    fn read_changelog(&self, since_gen: u64) -> Result<Vec<ChangelogEntry>> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, gen, table_name, op, pk, dst_pk, payload_json
             FROM __lb_changelog WHERE gen > ?1 ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map(params![since_gen as i64], |r| {
            let op_str: String = r.get(3)?;
            let payload_json: String = r.get(6)?;
            let row: Vec<SqliteCell> = serde_json::from_str(&payload_json).unwrap_or_default();
            let pk: Option<i64> = r.get(4)?;
            let dst_pk: Option<i64> = r.get(5)?;
            Ok(ChangelogEntry {
                seq: r.get(0)?,
                generation: r.get::<_, i64>(1)? as u64,
                table_name: r.get(2)?,
                op: if op_str == "delete" {
                    ChangelogOp::Delete
                } else {
                    ChangelogOp::Upsert
                },
                row,
                pk: pk.map(SqliteCell::Integer),
                dst_pk: dst_pk.map(SqliteCell::Integer),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    fn read_all_rows(&self, sqlite_table: &str) -> Result<Vec<Vec<SqliteCell>>> {
        match sqlite_table {
            "node_Vertex" => {
                let mut stmt = self
                    .conn
                    .prepare("SELECT id, cluster, label FROM node_Vertex ORDER BY id")?;
                let rows = stmt.query_map([], |r| {
                    Ok(vec![
                        SqliteCell::Integer(r.get(0)?),
                        SqliteCell::Integer(r.get(1)?),
                        SqliteCell::Text(r.get(2)?),
                    ])
                })?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            }
            "rel_Edge" => {
                let mut stmt = self
                    .conn
                    .prepare("SELECT src_id, dst_id, weight FROM rel_Edge")?;
                let rows = stmt.query_map([], |r| {
                    Ok(vec![
                        SqliteCell::Integer(r.get(0)?),
                        SqliteCell::Integer(r.get(1)?),
                        SqliteCell::Real(r.get(2)?),
                    ])
                })?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            }
            other => anyhow::bail!("unknown table {other}"),
        }
    }

    fn compact_changelog(&self, through_gen: u64) -> Result<()> {
        self.conn.execute(
            "DELETE FROM __lb_changelog WHERE gen <= ?1",
            params![through_gen as i64],
        )?;
        self.reset_dirty()?;
        Ok(())
    }
}

#[test]
fn cold_build_incremental_delta_rebuild_and_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sqlite_path = dir.path().join("part0.sqlite");
    let lb_path = dir.path().join("part0.lbdb");

    let cfg = LadybugConfig {
        cache_dir: dir.path().to_path_buf(),
        rebuild_churn_threshold: 0.50,
        ..LadybugConfig::default()
    };
    let engine = SyncEngine::new(cfg.clone());
    let src = LocalSqliteGraph::open(&sqlite_path)?;

    // Seed 4 vertices and 3 edges.
    src.upsert_vertex(1, 0, "a")?;
    src.upsert_vertex(2, 0, "b")?;
    src.upsert_vertex(3, 1, "c")?;
    src.upsert_vertex(4, 1, "d")?;
    src.add_edge(1, 2, 1.0)?;
    src.add_edge(2, 3, 2.0)?;
    src.add_edge(3, 4, 3.0)?;

    // Cold start triggers full CSR rebuild.
    let mut session = Session::open(&lb_path, cfg.query_timeout_ms, cfg.max_response_bytes)?;
    let s1 = engine.sync(&mut session, &src, SyncMode::Auto)?;
    assert!(s1.rebuilt);
    assert_eq!(s1.via, "csr_rebuild");
    src.reset_dirty()?;

    // No-op when already caught up.
    let s_noop = engine.sync(&mut session, &src, SyncMode::Auto)?;
    assert_eq!(s_noop.via, "noop");

    // Small incremental mutation: move vertex 2 to cluster 1, delete edge 2->3, add 1->4.
    src.upsert_vertex(2, 1, "b_moved")?;
    src.delete_edge(2, 3)?;
    src.add_edge(1, 4, 5.0)?;

    let s2 = engine.sync(&mut session, &src, SyncMode::Auto)?;
    assert!(!s2.rebuilt);
    assert_eq!(s2.via, "embedded_delta");

    // Verify Cypher sees updated vertex and edges.
    let q = session.query(
        "MATCH (v:Vertex) WHERE v.id = $id RETURN v.cluster, v.label",
        &[("id", CypherValue::Int64(2))],
    )?;
    assert_eq!(
        q.rows,
        vec![vec![
            CypherValue::Int64(1),
            CypherValue::String("b_moved".into()),
        ]]
    );
    let edge_count = session.query("MATCH ()-[e:Edge]->() RETURN count(e)", &[])?;
    assert_eq!(edge_count.rows, vec![vec![CypherValue::Int64(3)]]);

    // Warm reopen retains synced_gen sidecar.
    drop(session);
    let mut reopened = Session::open(&lb_path, cfg.query_timeout_ms, cfg.max_response_bytes)?;
    assert_eq!(reopened.synced_gen(), s2.synced_gen);
    assert_eq!(
        engine.sync(&mut reopened, &src, SyncMode::Auto)?.via,
        "noop"
    );

    // Forced full CSR rebuild produces identical query results.
    let s3 = engine.sync(&mut reopened, &src, SyncMode::ForceRebuild)?;
    assert!(s3.rebuilt);
    let edge_count_after = reopened.query("MATCH ()-[e:Edge]->() RETURN count(e)", &[])?;
    assert_eq!(edge_count_after.rows, vec![vec![CypherValue::Int64(3)]]);

    // Crash recovery: wipe .lbdb files and rebuild from SQLite.
    drop(reopened);
    ladybug_embedded::session::remove_db_files(&lb_path);
    let mut recovered = Session::open(&lb_path, cfg.query_timeout_ms, cfg.max_response_bytes)?;
    assert_eq!(recovered.synced_gen(), 0);
    let s4 = engine.sync(&mut recovered, &src, SyncMode::Auto)?;
    assert!(s4.rebuilt);
    let v_count = recovered.query("MATCH (v:Vertex) RETURN count(v)", &[])?;
    assert_eq!(v_count.rows, vec![vec![CypherValue::Int64(4)]]);

    Ok(())
}

#[test]
fn same_host_attach_queries_sibling_partition() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = LadybugConfig {
        cache_dir: dir.path().to_path_buf(),
        ..LadybugConfig::default()
    };
    let engine = SyncEngine::new(cfg.clone());

    let src0 = LocalSqliteGraph::open(&dir.path().join("p0.sqlite"))?;
    src0.upsert_vertex(1, 0, "alice")?;
    let mut sess0 = Session::open(dir.path().join("p0.lbdb"), cfg.query_timeout_ms, cfg.max_response_bytes)?;
    engine.sync(&mut sess0, &src0, SyncMode::Auto)?;

    let src1 = LocalSqliteGraph::open(&dir.path().join("p1.sqlite"))?;
    src1.upsert_vertex(2, 1, "bob")?;
    let mut sess1 = Session::open(dir.path().join("p1.lbdb"), cfg.query_timeout_ms, cfg.max_response_bytes)?;
    engine.sync(&mut sess1, &src1, SyncMode::Auto)?;
    let p1_path = sess1.path().unwrap().to_path_buf();
    // Release exclusive file handle on p1 before attaching from p0.
    drop(sess1);

    let res = sess0.query_with_attached(
        "MATCH (b:p1.Vertex) WHERE b.id = 2 RETURN b.label",
        &[],
        &[AttachedPartition {
            alias: "p1".into(),
            path: p1_path,
        }],
    )?;
    assert_eq!(res.rows, vec![vec![CypherValue::String("bob".into())]]);
    Ok(())
}
