//! 3-partition LadybugDB + SQLite graph demo runner.
//!
//! Creates 3 independent SQLite partitions (p0, p1, p2) paired 1:1 with 3 co-located
//! LadybugDB `.lbdb` CSR stores via `ladybug-embedded::SyncEngine`:
//! 1. Seeds a 9-vertex "house + bridge + tail" graph split across 3 partitions.
//! 2. Runs k-core or WCC iteratively, printing superstep convergence.
//! 3. **Swaps nodes across partitions** (moving vertices p0 <-> p1 <-> p2 in SQLite,
//!    rewiring incident edges, bumping `write_gen`, and logging to `__lb_changelog`).
//! 4. Syncs each SQLite partition -> its 1:1 `.lbdb` CSR cache (`csr_rebuild` / `embedded_delta`).
//! 5. Queries all 3 `.lbdb` partitions with Cypher (including cross-partition `ATTACH`).
//! 6. Prints per-partition load metrics (`size_bytes`, `row_count`, `qps_milli`) matching
//!    Depot's `TabletLoadMetrics` policy balancer input.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Result;
use example_ladybug_graph::algorithm::{self, VertexState};
use example_ladybug_graph::schema::INIT_SCHEMA_SQL;
use ladybug_embedded::{
	AttachedPartition, ChangelogEntry, ChangelogOp, LadybugConfig, MappedColumn, MappedNodeTable,
	MappedRelTable, MappedTable, Session, SqliteCell, SqliteSource, SqliteSyncState, SqliteType,
	SyncEngine, SyncMode,
};
use rusqlite::{Connection as SqliteConn, params};

const NUM_PARTITIONS: usize = 3;

struct PartitionStore {
	id: usize,
	sqlite_path: PathBuf,
	lb_path: PathBuf,
	conn: SqliteConn,
}

impl PartitionStore {
	fn open(dir: &Path, id: usize) -> Result<Self> {
		let sqlite_path = dir.join(format!("p{id}.sqlite"));
		let lb_path = dir.join(format!("p{id}.lbdb"));
		let conn = SqliteConn::open(&sqlite_path)?;
		conn.execute_batch("PRAGMA journal_mode=WAL;")?;
		conn.execute_batch(INIT_SCHEMA_SQL)?;
		Ok(Self {
			id,
			sqlite_path,
			lb_path,
			conn,
		})
	}

	fn bump_gen(&self, dirty_delta: u64) -> Result<u64> {
		self.conn.execute(
			"UPDATE __lb_sync_state SET write_gen = write_gen + 1, dirty_rows = dirty_rows + ?1 WHERE id = 1",
			params![dirty_delta as i64],
		)?;
		let generation: u64 = self.conn.query_row(
			"SELECT write_gen FROM __lb_sync_state WHERE id = 1",
			[],
			|r| r.get(0),
		)?;
		Ok(generation)
	}

	fn upsert_vertex(&self, v: &VertexState, generation: u64) -> Result<()> {
		self.conn.execute(
			"INSERT INTO node_Vertex (id, cluster, degree, core, active, label)
			 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
			 ON CONFLICT(id) DO UPDATE SET
			   cluster = excluded.cluster,
			   degree = excluded.degree,
			   core = excluded.core,
			   active = excluded.active,
			   label = excluded.label",
			params![v.id, v.cluster, v.degree, v.core, v.active, v.label],
		)?;
		let payload = example_ladybug_graph::schema::vertex_payload_json(
			v.id, v.cluster, v.degree, v.core, v.active, &v.label,
		);
		self.conn.execute(
			"INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json)
			 VALUES (?1, 'node_Vertex', 'upsert', ?2, NULL, ?3)",
			params![generation as i64, v.id, payload],
		)?;
		Ok(())
	}

	fn delete_vertex(&self, id: i64, generation: u64) -> Result<()> {
		self.conn
			.execute("DELETE FROM rel_Edge WHERE src_id = ?1 OR dst_id = ?1", params![id])?;
		self.conn
			.execute("DELETE FROM node_Vertex WHERE id = ?1", params![id])?;
		self.conn.execute(
			"INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json)
			 VALUES (?1, 'node_Vertex', 'delete', ?2, NULL, '[]')",
			params![generation as i64, id],
		)?;
		Ok(())
	}

	fn add_edge(&self, src: i64, dst: i64, weight: f64, generation: u64) -> Result<()> {
		self.conn.execute(
			"INSERT INTO rel_Edge (src_id, dst_id, weight) VALUES (?1, ?2, ?3)",
			params![src, dst, weight],
		)?;
		let payload = example_ladybug_graph::schema::edge_payload_json(src, dst, weight);
		self.conn.execute(
			"INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json)
			 VALUES (?1, 'rel_Edge', 'upsert', ?2, ?3, ?4)",
			params![generation as i64, src, dst, payload],
		)?;
		Ok(())
	}

	fn load_vertices(&self) -> Result<Vec<VertexState>> {
		let mut stmt = self.conn.prepare(
			"SELECT id, cluster, degree, core, active, label FROM node_Vertex ORDER BY id",
		)?;
		let rows = stmt.query_map([], |r| {
			Ok(VertexState {
				id: r.get(0)?,
				cluster: r.get(1)?,
				degree: r.get(2)?,
				core: r.get(3)?,
				active: r.get(4)?,
				label: r.get(5)?,
			})
		})?;
		Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
	}

	fn size_bytes(&self) -> u64 {
		let sql_sz = std::fs::metadata(&self.sqlite_path).map_or(0, |m| m.len());
		let lb_sz = std::fs::metadata(&self.lb_path).map_or(0, |m| m.len());
		sql_sz + lb_sz
	}
}

impl SqliteSource for PartitionStore {
	fn sqlite_file_path(&self) -> Option<&Path> {
		Some(&self.sqlite_path)
	}

	fn sync_state(&self) -> Result<SqliteSyncState> {
		let (write_gen, dirty_rows): (u64, u64) = self.conn.query_row(
			"SELECT write_gen, dirty_rows FROM __lb_sync_state WHERE id = 1",
			[],
			|r| Ok((r.get(0)?, r.get(1)?)),
		)?;
		let v: u64 = self
			.conn
			.query_row("SELECT COUNT(*) FROM node_Vertex", [], |r| r.get(0))?;
		let e: u64 = self
			.conn
			.query_row("SELECT COUNT(*) FROM rel_Edge", [], |r| r.get(0))?;
		Ok(SqliteSyncState {
			write_gen,
			dirty_rows,
			total_rows: v + e,
		})
	}

	fn discover_tables(&self) -> Result<Vec<MappedTable>> {
		Ok(vec![
			MappedTable::Node(MappedNodeTable {
				sqlite_table: "node_Vertex".into(),
				label: "Vertex".into(),
				pk_column: "id".into(),
				columns: vec![
					MappedColumn { name: "id".into(), sqlite_type: SqliteType::Integer, is_pk: true },
					MappedColumn { name: "cluster".into(), sqlite_type: SqliteType::Integer, is_pk: false },
					MappedColumn { name: "degree".into(), sqlite_type: SqliteType::Integer, is_pk: false },
					MappedColumn { name: "core".into(), sqlite_type: SqliteType::Integer, is_pk: false },
					MappedColumn { name: "active".into(), sqlite_type: SqliteType::Integer, is_pk: false },
					MappedColumn { name: "label".into(), sqlite_type: SqliteType::Text, is_pk: false },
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
				let mut stmt = self.conn.prepare(
					"SELECT id, cluster, degree, core, active, label FROM node_Vertex ORDER BY id",
				)?;
				let rows = stmt.query_map([], |r| {
					Ok(vec![
						SqliteCell::Integer(r.get(0)?),
						SqliteCell::Integer(r.get(1)?),
						SqliteCell::Integer(r.get(2)?),
						SqliteCell::Integer(r.get(3)?),
						SqliteCell::Integer(r.get(4)?),
						SqliteCell::Text(r.get(5)?),
					])
				})?;
				Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
			}
			"rel_Edge" => {
				let mut stmt = self.conn.prepare("SELECT src_id, dst_id, weight FROM rel_Edge")?;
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
		self.conn
			.execute("UPDATE __lb_sync_state SET dirty_rows = 0 WHERE id = 1", [])?;
		Ok(())
	}
}

fn print_partitions(partitions: &[PartitionStore], title: &str) -> Result<()> {
	println!("\n=== {title} ===");
	for p in partitions {
		let verts = p.load_vertices()?;
		let summary: Vec<String> = verts
			.iter()
			.map(|v| format!("id={} c={} deg={} core={} active={}", v.id, v.cluster, v.degree, v.core, v.active))
			.collect();
		println!("  partition p{}: [{}]", p.id, summary.join(" | "));
	}
	Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
	let args: Vec<String> = std::env::args().collect();
	let algo = args.get(1).map(String::as_str).unwrap_or("kcore");
	let k: i64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(2);

	let endpoints = std::env::var("RIVET_ENDPOINTS").unwrap_or_default();
	let _registry = example_ladybug_graph::registry();

	println!("============================================================");
	println!("  ladybug-graph Rivet v3 — 3-Partition Demo (algo={algo}, k={k})");
	if !endpoints.is_empty() {
		println!("  Rivet endpoints configured: {endpoints}");
	} else {
		println!("  Mode: local 3-partition SQLite <-> LadybugDB CSR");
	}
	println!("============================================================");

	let tmp_dir = tempfile::tempdir()?;
	let data_dir = std::env::var("LADYBUG_DEMO_DIR")
		.map(PathBuf::from)
		.unwrap_or_else(|_| tmp_dir.path().to_path_buf());
	std::fs::create_dir_all(&data_dir)?;

	let cfg = LadybugConfig {
		cache_dir: data_dir.clone(),
		rebuild_churn_threshold: 0.40,
		..LadybugConfig::default()
	};
	let sync_engine = SyncEngine::new(cfg.clone());

	let partitions: Vec<PartitionStore> = (0..NUM_PARTITIONS)
		.map(|i| PartitionStore::open(&data_dir, i))
		.collect::<Result<_>>()?;
	let mut sessions: Vec<Session> = partitions
		.iter()
		.map(|p| Session::open(&p.lb_path, cfg.query_timeout_ms, cfg.max_response_bytes))
		.collect::<Result<_>>()?;

	// 1. Seed a 9-vertex graph across 3 partitions (triangle in p0, square in p1, tail in p2).
	let mut all_vertices = vec![
		VertexState { id: 0, cluster: 0, degree: 0, core: 0, active: 1, label: "v0".into() },
		VertexState { id: 1, cluster: 0, degree: 0, core: 0, active: 1, label: "v1".into() },
		VertexState { id: 2, cluster: 0, degree: 0, core: 0, active: 1, label: "v2".into() },
		VertexState { id: 3, cluster: 1, degree: 0, core: 0, active: 1, label: "v3".into() },
		VertexState { id: 4, cluster: 1, degree: 0, core: 0, active: 1, label: "v4".into() },
		VertexState { id: 5, cluster: 1, degree: 0, core: 0, active: 1, label: "v5".into() },
		VertexState { id: 6, cluster: 2, degree: 0, core: 0, active: 1, label: "v6".into() },
		VertexState { id: 7, cluster: 2, degree: 0, core: 0, active: 1, label: "v7".into() },
		VertexState { id: 8, cluster: 2, degree: 0, core: 0, active: 1, label: "v8".into() },
	];
	let all_edges: Vec<(i64, i64)> = vec![
		// p0 triangle
		(0, 1), (1, 2), (2, 0),
		// cross p0 -> p1
		(2, 3),
		// p1 triangle
		(3, 4), (4, 5), (5, 3),
		// cross p1 -> p2 tail
		(5, 6), (6, 7), (7, 8),
	];

	for p in &partitions {
		let g = p.bump_gen(3)?;
		for v in all_vertices.iter().filter(|v| v.cluster as usize == p.id) {
			p.upsert_vertex(v, g)?;
		}
		for &(s, d) in &all_edges {
			let sp = all_vertices.iter().find(|v| v.id == s).unwrap().cluster as usize;
			let dp = all_vertices.iter().find(|v| v.id == d).unwrap().cluster as usize;
			if sp == p.id && dp == p.id {
				p.add_edge(s, d, 1.0, g)?;
			}
		}
	}
	print_partitions(&partitions, "1. Seeded 3 partitions (SQLite source of truth)")?;

	// Initial sync -> cold CSR rebuild for all 3 .lbdb files.
	println!("\n=== 2. Initial SQLite -> LadybugDB CSR sync ===");
	for (i, p) in partitions.iter().enumerate() {
		let stats = sync_engine.sync(&mut sessions[i], p, SyncMode::Auto)?;
		println!(
			"  p{i} synced: gen={} via={} rebuilt={} rows_upserted={}",
			stats.synced_gen, stats.via, stats.rebuilt, stats.rows_upserted
		);
	}

	// 3. Run graph algorithm across the global view of the 3 partitions.
	let initial_partition: BTreeMap<i64, usize> = all_vertices
		.iter()
		.map(|v| (v.id, v.cluster as usize))
		.collect();
	let (supersteps, changed) = match algo {
		"wcc" | "WCC" => algorithm::compute_wcc(&mut all_vertices, &all_edges),
		_ => algorithm::compute_kcore(&mut all_vertices, &all_edges, k),
	};
	println!(
		"\n=== 3. Algorithm '{algo}' converged in {supersteps} supersteps ({} vertices changed) ===",
		changed.len()
	);

	// 4. Move vertices between partitions based on algorithm output and rewire intra-partition edges.
	let is_wcc = matches!(algo, "wcc" | "WCC");
	let move_plan: Vec<(i64, usize, usize)> = all_vertices
		.iter()
		.filter_map(|v| {
			let from_p = initial_partition[&v.id];
			let to_p = if is_wcc {
				// WCC: consolidate vertices onto their winning component's partition.
				(v.cluster.rem_euclid(NUM_PARTITIONS as i64)) as usize
			} else if v.active == 0 {
				// k-core: migrate peeled (inactive) vertices to cold partition p2.
				2
			} else {
				// Keep active k-core vertices balanced across hot partitions p0/p1.
				from_p.min(1)
			};
			(from_p != to_p).then_some((v.id, from_p, to_p))
		})
		.collect();

	println!(
		"\n=== 4. Algorithm-driven cross-partition moves ({} vertices migrating) ===",
		move_plan.len()
	);
	let mut current_partition = initial_partition.clone();
	for &(vid, from_p, to_p) in &move_plan {
		// Delete vertex and its old local edges from source partition.
		let g_from = partitions[from_p].bump_gen(1)?;
		partitions[from_p].delete_vertex(vid, g_from)?;

		// Upsert vertex into destination partition.
		let v = all_vertices.iter().find(|v| v.id == vid).unwrap();
		let g_to = partitions[to_p].bump_gen(1)?;
		partitions[to_p].upsert_vertex(v, g_to)?;
		current_partition.insert(vid, to_p);
		println!("  moved vertex {vid}: p{from_p} -> p{to_p} (cluster={}, active={})", v.cluster, v.active);
	}

	// Update in-place vertices that did not migrate.
	for v in &all_vertices {
		let p_idx = current_partition[&v.id];
		let g = partitions[p_idx].bump_gen(1)?;
		partitions[p_idx].upsert_vertex(v, g)?;
	}

	// Rewire intra-partition edges cleanly across all 3 partitions from the post-move layout.
	for p in &partitions {
		p.conn.execute("DELETE FROM rel_Edge", [])?;
	}
	for &(s, d) in &all_edges {
		let sp = current_partition[&s];
		let dp = current_partition[&d];
		if sp == dp {
			let g = partitions[sp].bump_gen(1)?;
			partitions[sp].add_edge(s, d, 1.0, g)?;
		}
	}
	print_partitions(&partitions, "Post-migration SQLite partition layout (edges rewired)")?;

	// 5. Sync SQLite -> LadybugDB CSR after algorithm + node swaps.
	println!("\n=== 5. Post-swap SQLite -> LadybugDB CSR sync ===");
	for (i, p) in partitions.iter().enumerate() {
		let stats = sync_engine.sync(&mut sessions[i], p, SyncMode::Auto)?;
		println!(
			"  p{i} synced: gen={} via={} rebuilt={} upserted={} deleted={}",
			stats.synced_gen, stats.via, stats.rebuilt, stats.rows_upserted, stats.rows_deleted
		);
	}

	// 6. Query across all 3 .lbdb partitions using Cypher + ATTACH.
	println!("\n=== 6. Cross-partition Cypher query via ATTACH (dbtype lbug) ===");
	let p0_path = partitions[0].lb_path.clone();
	let p1_path = partitions[1].lb_path.clone();
	let p2_path = partitions[2].lb_path.clone();
	// Drop exclusive file handles on p1/p2 before attaching them from p0.
	let mut iter_sessions = sessions.into_iter();
	let p0_session = iter_sessions.next().unwrap();
	drop(iter_sessions);

	let attached = vec![
		AttachedPartition { alias: "p1".into(), path: p1_path },
		AttachedPartition { alias: "p2".into(), path: p2_path },
	];
	let q0 = p0_session.query("MATCH (v:Vertex) RETURN v.id, v.cluster, v.active ORDER BY v.id", &[])?;
	let q1 = p0_session.query_with_attached(
		"MATCH (v:p1.Vertex) RETURN v.id, v.cluster, v.active ORDER BY v.id",
		&[],
		&attached[..1],
	)?;
	drop(p0_session);
	let p0_session = Session::open(&p0_path, cfg.query_timeout_ms, cfg.max_response_bytes)?;
	let q2 = p0_session.query_with_attached(
		"MATCH (v:p2.Vertex) RETURN v.id, v.cluster, v.active ORDER BY v.id",
		&[],
		&attached[1..],
	)?;
	println!("  Cypher p0 (local):     {} rows (synced_gen={})", q0.rows.len(), q0.synced_gen);
	println!("  Cypher p1 (attached):  {} rows", q1.rows.len());
	println!("  Cypher p2 (attached):  {} rows", q2.rows.len());

	// 7. Print per-partition Depot load metrics summary.
	println!("\n=== 7. Per-partition TabletLoadMetrics summary (Depot policy balancing) ===");
	let mut weights: BTreeMap<usize, (u64, u64)> = BTreeMap::new();
	for p in &partitions {
		let state = p.sync_state()?;
		let size = p.size_bytes();
		weights.insert(p.id, (size, state.total_rows));
		println!(
			"  p{}: size_bytes={} row_count={} write_gen={} lbdb={}",
			p.id, size, state.total_rows, state.write_gen, p.lb_path.display()
		);
	}
	let hottest = weights.iter().max_by_key(|(_, (sz, rows))| (*rows, *sz)).unwrap();
	println!(
		"  -> Policy balancer heaviest partition: p{} ({} rows, {} bytes)",
		hottest.0, hottest.1.1, hottest.1.0
	);
	println!("\nDone! Data dir: {}", data_dir.display());
	Ok(())
}
