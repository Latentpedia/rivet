//! Feature-gated LadybugDB CSR cache bound 1:1 to a `pegboard-envoy` actor SQLite `Lane`.
//!
//! Shares the lane's `OwnedEpoch`, Depot volume lease, `UnconfirmedDepotOperation` fence, and
//! idle expiry queue. Every SQLite write commit on the lane bumps `Actor::sqlite_commit_gen`;
//! `sync_session` and `query_session` lazily materialize or incrementally sync the co-located
//! `<cache_dir>/<actor_id>/<create_unix_ms>.lbdb` file on `LadybugPool`.

use std::sync::Arc;

use anyhow::{Context, Result};
use ladybug_embedded::{
	AttachedPartition, ChangelogEntry, ChangelogOp, CypherValue, LadybugConfig, LadybugPool,
	MappedColumn, MappedNodeTable, MappedRelTable, MappedTable, QueryResult, Session, SqliteCell,
	SqliteSource, SqliteSyncState, SqliteType, SyncEngine, SyncMode, SyncStats,
	discover_node_label, discover_rel_type,
};
use sqlite_embedded::{
	database::NativeDatabaseHandle,
	query::{BindParam, ColumnValue},
};

/// Shared per-`Sessions` LadybugDB runtime configuration and blocking worker pool.
#[derive(Clone)]
pub struct Runtime {
	pub config: Arc<LadybugConfig>,
	pub pool: LadybugPool,
}

impl Runtime {
	pub fn new(config: LadybugConfig) -> Self {
		let pool = LadybugPool::new(config.worker_threads);
		Self {
			config: Arc::new(config),
			pool,
		}
	}
}

/// Adapts a `pegboard-envoy` actor's `NativeDatabaseHandle` (Depot-backed VFS) to
/// `ladybug_embedded::SqliteSource`. Runs only inside `LadybugPool`'s blocking worker threads.
struct NativeSqliteSource {
	handle: NativeDatabaseHandle,
	runtime: tokio::runtime::Handle,
}

impl NativeSqliteSource {
	fn query(
		&self,
		sql: &str,
		params: Option<Vec<BindParam>>,
	) -> Result<sqlite_embedded::query::QueryResult> {
		self.runtime.block_on(self.handle.query(sql.to_string(), params))
	}
}

fn col_to_cell(col: &ColumnValue) -> SqliteCell {
	match col {
		ColumnValue::Null => SqliteCell::Null,
		ColumnValue::Integer(v) => SqliteCell::Integer(*v),
		ColumnValue::Float(v) => SqliteCell::Real(*v),
		ColumnValue::Text(v) => SqliteCell::Text(v.clone()),
		ColumnValue::Blob(v) => SqliteCell::Blob(v.clone()),
	}
}

impl SqliteSource for NativeSqliteSource {
	fn sync_state(&self) -> Result<SqliteSyncState> {
		let (write_gen, dirty_rows) = match self.query(
			"SELECT write_gen, dirty_rows FROM __lb_sync_state WHERE id = 1",
			None,
		) {
			Ok(res) => match res.rows.first() {
				Some(row) => {
					let wg = match row.first() {
						Some(ColumnValue::Integer(v)) if *v >= 0 => *v as u64,
						_ => 0,
					};
					let dr = match row.get(1) {
						Some(ColumnValue::Integer(v)) if *v >= 0 => *v as u64,
						_ => 0,
					};
					(wg, dr)
				}
				None => (0, 0),
			},
			Err(_) => (0, 0),
		};

		let mut total_rows = 0u64;
		if let Ok(tables) = self.discover_tables() {
			for table in tables {
				let name = match table {
					MappedTable::Node(n) => n.sqlite_table,
					MappedTable::Rel(r) => r.sqlite_table,
				};
				if let Ok(res) = self.query(&format!("SELECT COUNT(*) FROM \"{name}\""), None)
					&& let Some(ColumnValue::Integer(c)) = res.rows.first().and_then(|r| r.first())
				{
					total_rows = total_rows.saturating_add((*c).max(0) as u64);
				}
			}
		}

		Ok(SqliteSyncState {
			write_gen,
			dirty_rows,
			total_rows,
		})
	}

	fn discover_tables(&self) -> Result<Vec<MappedTable>> {
		let res = self.query(
			"SELECT name FROM sqlite_master WHERE type = 'table' AND (name LIKE 'node_%' OR name LIKE 'rel_%') ORDER BY name",
			None,
		)?;
		let mut nodes = Vec::new();
		let mut rels = Vec::new();
		for row in res.rows {
			let Some(ColumnValue::Text(table_name)) = row.first() else {
				continue;
			};
			if let Some(label) = discover_node_label(table_name) {
				let info = self.query(&format!("PRAGMA table_info(\"{table_name}\")"), None)?;
				let mut columns = Vec::new();
				let mut pk_column = None;
				for col in info.rows {
					let name = match col.get(1) {
						Some(ColumnValue::Text(s)) => s.clone(),
						_ => continue,
					};
					let decl = match col.get(2) {
						Some(ColumnValue::Text(s)) => s.as_str(),
						_ => "TEXT",
					};
					let is_pk = matches!(col.get(5), Some(ColumnValue::Integer(1)));
					if is_pk {
						pk_column = Some(name.clone());
					}
					columns.push(MappedColumn {
						name,
						sqlite_type: SqliteType::from_declared(decl),
						is_pk,
					});
				}
				if let Some(pk_column) = pk_column {
					nodes.push(MappedTable::Node(MappedNodeTable {
						sqlite_table: table_name.clone(),
						label: label.to_string(),
						pk_column,
						columns,
					}));
				}
			} else if let Some(rel_type) = discover_rel_type(table_name) {
				let info = self.query(&format!("PRAGMA table_info(\"{table_name}\")"), None)?;
				let mut properties = Vec::new();
				for col in info.rows {
					let name = match col.get(1) {
						Some(ColumnValue::Text(s)) => s.clone(),
						_ => continue,
					};
					if name == "src_id" || name == "dst_id" {
						continue;
					}
					let decl = match col.get(2) {
						Some(ColumnValue::Text(s)) => s.as_str(),
						_ => "TEXT",
					};
					properties.push(MappedColumn {
						name,
						sqlite_type: SqliteType::from_declared(decl),
						is_pk: false,
					});
				}
				let mut src_label = "Vertex".to_string();
				let mut dst_label = "Vertex".to_string();
				if let Ok(fks) = self.query(&format!("PRAGMA foreign_key_list(\"{table_name}\")"), None)
				{
					for fk in fks.rows {
						let target = match fk.get(2) {
							Some(ColumnValue::Text(s)) => s.as_str(),
							_ => continue,
						};
						let from = match fk.get(3) {
							Some(ColumnValue::Text(s)) => s.as_str(),
							_ => continue,
						};
						if let Some(label) = discover_node_label(target) {
							if from == "src_id" {
								src_label = label.to_string();
							} else if from == "dst_id" {
								dst_label = label.to_string();
							}
						}
					}
				}
				rels.push(MappedTable::Rel(MappedRelTable {
					sqlite_table: table_name.clone(),
					rel_type: rel_type.to_string(),
					src_label,
					dst_label,
					src_column: "src_id".into(),
					dst_column: "dst_id".into(),
					properties,
				}));
			}
		}
		nodes.extend(rels);
		Ok(nodes)
	}

	fn read_changelog(&self, since_gen: u64) -> Result<Vec<ChangelogEntry>> {
		let res = match self.query(
			"SELECT seq, gen, table_name, op, pk, dst_pk, payload_json FROM __lb_changelog WHERE gen > ?1 ORDER BY seq ASC",
			Some(vec![BindParam::Integer(since_gen as i64)]),
		) {
			Ok(res) => res,
			Err(_) => return Ok(Vec::new()),
		};
		let mut out = Vec::with_capacity(res.rows.len());
		for row in res.rows {
			let seq = match row.first() {
				Some(ColumnValue::Integer(v)) => *v,
				_ => continue,
			};
			let generation = match row.get(1) {
				Some(ColumnValue::Integer(v)) if *v >= 0 => *v as u64,
				_ => continue,
			};
			let table_name = match row.get(2) {
				Some(ColumnValue::Text(s)) => s.clone(),
				_ => continue,
			};
			let op = match row.get(3) {
				Some(ColumnValue::Text(s)) if s == "delete" => ChangelogOp::Delete,
				_ => ChangelogOp::Upsert,
			};
			let pk = row.get(4).and_then(|c| match c {
				ColumnValue::Null => None,
				other => Some(col_to_cell(other)),
			});
			let dst_pk = row.get(5).and_then(|c| match c {
				ColumnValue::Null => None,
				other => Some(col_to_cell(other)),
			});
			let payload = match row.get(6) {
				Some(ColumnValue::Text(s)) => {
					serde_json::from_str::<Vec<SqliteCell>>(s).unwrap_or_default()
				}
				_ => Vec::new(),
			};
			out.push(ChangelogEntry {
				seq,
				generation,
				table_name,
				op,
				row: payload,
				pk,
				dst_pk,
			});
		}
		Ok(out)
	}

	fn read_all_rows(&self, sqlite_table: &str) -> Result<Vec<Vec<SqliteCell>>> {
		let res = self.query(&format!("SELECT * FROM \"{sqlite_table}\""), None)?;
		Ok(res
			.rows
			.into_iter()
			.map(|row| row.iter().map(col_to_cell).collect())
			.collect())
	}

	fn compact_changelog(&self, through_gen: u64) -> Result<()> {
		let _ = self.runtime.block_on(self.handle.execute(
			"DELETE FROM __lb_changelog WHERE gen <= ?1".to_string(),
			Some(vec![BindParam::Integer(through_gen as i64)]),
		));
		let _ = self.runtime.block_on(self.handle.execute(
			"UPDATE __lb_sync_state SET dirty_rows = 0 WHERE id = 1".to_string(),
			None,
		));
		Ok(())
	}
}

/// Ensures `session` is open at `<cache_dir>/<actor_id>/<create_unix_ms>.lbdb` and synchronized
/// to `target_gen` (using `LadybugPool` so Tokio threads never block).
pub(super) async fn sync_session(
	runtime: &Runtime,
	actor_id: &str,
	create_unix_ms: i64,
	existing: Option<Session>,
	sqlite_handle: NativeDatabaseHandle,
	mode: SyncMode,
) -> Result<(Session, SyncStats)> {
	let db_path = runtime.config.partition_path(actor_id, create_unix_ms);
	let config = (*runtime.config).clone();
	#[allow(
		clippy::disallowed_methods,
		reason = "the LadybugDB sync adapter drives the in-process Depot VFS handle from a blocking worker"
	)]
	let tokio_handle = tokio::runtime::Handle::current();

	runtime
		.pool
		.run(move || {
			let mut session = match existing {
				Some(s) => s,
				None => Session::open(
					&db_path,
					config.query_timeout_ms,
					config.max_response_bytes,
				)?,
			};
			let source = NativeSqliteSource {
				handle: sqlite_handle,
				runtime: tokio_handle,
			};
			let engine = SyncEngine::new(config);
			let stats = engine.sync(&mut session, &source, mode)?;
			Ok((session, stats))
		})
		.await
}

/// Executes a parameterized Cypher query against `session` on `LadybugPool`.
pub(super) async fn query_session(
	runtime: &Runtime,
	session: Session,
	cypher: String,
	params: Vec<(String, CypherValue)>,
	attached: Vec<AttachedPartition>,
) -> Result<(Session, QueryResult)> {
	runtime
		.pool
		.run(move || {
			let borrowed: Vec<(&str, CypherValue)> = params
				.iter()
				.map(|(k, v)| (k.as_str(), v.clone()))
				.collect();
			let result = session
				.query_with_attached(&cypher, &borrowed, &attached)
				.context("executing actor cypher query")?;
			Ok((session, result))
		})
		.await
}
