//! Rivet v3 `GraphPartition` actor.
//!
//! Each actor owns one graph partition backed by:
//! 1. **Depot SQLite (`ctx.sql()`)**: durable source of truth for mutable graph writes,
//!    node swaps/reordering, and iterative k-core/WCC supersteps.
//! 2. **Co-located LadybugDB CSR (`ctx.cypher()`)**: 1:1 `.lbdb` projection managed by
//!    `pegboard-envoy`'s `Lane` (compiled with `--features ladybug`), lazily synced from
//!    SQLite on Cypher queries or flushed explicitly via [`SyncCsr`].

pub mod algorithm;
pub mod schema;

use std::sync::Arc;

use algorithm::VertexState;
use async_trait::async_trait;
use rivetkit::prelude::*;
use rivetkit::{Action, BindParam, ColumnValue, Handler, Registry, action};
use schema::{EdgeInput, INIT_SCHEMA_SQL, VertexInput, edge_payload_json, vertex_payload_json};
use serde::{Deserialize, Serialize};

pub const ACTOR_NAME: &str = "graphPartition";

pub struct GraphPartition;

#[derive(Debug, Serialize, Deserialize)]
pub struct SeedGraph {
	pub vertices: Vec<VertexInput>,
	pub edges: Vec<EdgeInput>,
}

impl Action for SeedGraph {
	type Output = u64;
	const NAME: &'static str = "seedGraph";
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SwapClusters {
	pub swaps: Vec<(i64, i64)>,
}

impl Action for SwapClusters {
	type Output = u64;
	const NAME: &'static str = "swapClusters";
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RunKCore {
	pub k: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AlgoReport {
	pub supersteps: u64,
	pub changed_vertices: usize,
	pub write_gen: u64,
}

impl Action for RunKCore {
	type Output = AlgoReport;
	const NAME: &'static str = "runKCore";
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RunWcc;

impl Action for RunWcc {
	type Output = AlgoReport;
	const NAME: &'static str = "runWcc";
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SyncCsr {
	pub mode: CypherSyncMode,
}

impl Action for SyncCsr {
	type Output = CypherSyncResult;
	const NAME: &'static str = "syncCsr";
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryCypher {
	pub query: String,
	#[serde(default)]
	pub params: Vec<(String, CypherValue)>,
	#[serde(default)]
	pub min_generation: Option<u64>,
}

impl Action for QueryCypher {
	type Output = CypherQueryResult;
	const NAME: &'static str = "queryCypher";
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PartitionStats {
	pub vertex_count: u64,
	pub edge_count: u64,
	pub write_gen: u64,
	pub dirty_rows: u64,
}

impl Action for PartitionStats {
	type Output = PartitionStats;
	const NAME: &'static str = "partitionStats";
}

async fn bump_gen(ctx: &Ctx<GraphPartition>, dirty_delta: u64) -> Result<u64> {
	let res = ctx
		.sql()
		.execute(
			"UPDATE __lb_sync_state SET write_gen = write_gen + 1, dirty_rows = dirty_rows + ? WHERE id = 1 RETURNING write_gen",
			Some(vec![BindParam::Integer(dirty_delta as i64)]),
		)
		.await?;
	match res.rows.first().and_then(|r| r.first()) {
		Some(ColumnValue::Integer(g)) => Ok((*g).max(0) as u64),
		other => Err(anyhow!("expected integer write_gen, got {other:?}")),
	}
}

async fn load_graph(ctx: &Ctx<GraphPartition>) -> Result<(Vec<VertexState>, Vec<(i64, i64)>)> {
	let v_res = ctx
		.sql()
		.query(
			"SELECT id, cluster, degree, core, active, label FROM node_Vertex ORDER BY id",
			None,
		)
		.await?;
	let mut vertices = Vec::with_capacity(v_res.rows.len());
	for row in v_res.rows {
		if let (
			Some(ColumnValue::Integer(id)),
			Some(ColumnValue::Integer(cluster)),
			Some(ColumnValue::Integer(degree)),
			Some(ColumnValue::Integer(core)),
			Some(ColumnValue::Integer(active)),
			Some(ColumnValue::Text(label)),
		) = (
			row.first(),
			row.get(1),
			row.get(2),
			row.get(3),
			row.get(4),
			row.get(5),
		) {
			vertices.push(VertexState {
				id: *id,
				cluster: *cluster,
				degree: *degree,
				core: *core,
				active: *active,
				label: label.clone(),
			});
		}
	}

	let e_res = ctx
		.sql()
		.query("SELECT src_id, dst_id FROM rel_Edge", None)
		.await?;
	let mut edges = Vec::with_capacity(e_res.rows.len());
	for row in e_res.rows {
		if let (Some(ColumnValue::Integer(src)), Some(ColumnValue::Integer(dst))) =
			(row.first(), row.get(1))
		{
			edges.push((*src, *dst));
		}
	}
	Ok((vertices, edges))
}

async fn persist_vertices(
	ctx: &Ctx<GraphPartition>,
	vertices: &[VertexState],
	changed_ids: &[i64],
) -> Result<u64> {
	if changed_ids.is_empty() {
		let res = ctx
			.sql()
			.query("SELECT write_gen FROM __lb_sync_state WHERE id = 1", None)
			.await?;
		return Ok(match res.rows.first().and_then(|r| r.first()) {
			Some(ColumnValue::Integer(g)) => (*g).max(0) as u64,
			_ => 0,
		});
	}
	let generation = bump_gen(ctx, changed_ids.len() as u64).await?;
	for id in changed_ids {
		let Some(v) = vertices.iter().find(|v| v.id == *id) else {
			continue;
		};
		ctx.sql()
			.execute(
				"UPDATE node_Vertex SET cluster = ?, degree = ?, core = ?, active = ?, label = ? WHERE id = ?",
				Some(vec![
					BindParam::Integer(v.cluster),
					BindParam::Integer(v.degree),
					BindParam::Integer(v.core),
					BindParam::Integer(v.active),
					BindParam::Text(v.label.clone()),
					BindParam::Integer(v.id),
				]),
			)
			.await?;
		let payload = vertex_payload_json(v.id, v.cluster, v.degree, v.core, v.active, &v.label);
		ctx.sql()
			.execute(
				"INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json) VALUES (?, 'node_Vertex', 'upsert', ?, NULL, ?)",
				Some(vec![
					BindParam::Integer(generation as i64),
					BindParam::Integer(v.id),
					BindParam::Text(payload),
				]),
			)
			.await?;
	}
	Ok(generation)
}

#[async_trait]
impl Actor for GraphPartition {
	type Input = ();
	type Actions = (
		SeedGraph,
		SwapClusters,
		RunKCore,
		RunWcc,
		SyncCsr,
		QueryCypher,
		PartitionStats,
	);
	type Events = ();
	type ConnParams = ();
	type Action = action::Raw;

	async fn create(ctx: &Ctx<Self>) -> Result<Self> {
		ctx.sql().exec(INIT_SCHEMA_SQL).await?;
		Ok(Self)
	}
}

impl Handler<SeedGraph> for GraphPartition {
	async fn handle(self: Arc<Self>, ctx: Ctx<Self>, action: SeedGraph) -> Result<u64> {
		let delta = (action.vertices.len() + action.edges.len()) as u64;
		let generation = bump_gen(&ctx, delta).await?;
		for v in &action.vertices {
			ctx.sql()
				.execute(
					"INSERT INTO node_Vertex (id, cluster, degree, core, active, label) VALUES (?, ?, 0, 0, 1, ?)
					 ON CONFLICT(id) DO UPDATE SET cluster = excluded.cluster, label = excluded.label",
					Some(vec![
						BindParam::Integer(v.id),
						BindParam::Integer(v.cluster),
						BindParam::Text(v.label.clone()),
					]),
				)
				.await?;
			let payload = vertex_payload_json(v.id, v.cluster, 0, 0, 1, &v.label);
			ctx.sql()
				.execute(
					"INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json) VALUES (?, 'node_Vertex', 'upsert', ?, NULL, ?)",
					Some(vec![
						BindParam::Integer(generation as i64),
						BindParam::Integer(v.id),
						BindParam::Text(payload),
					]),
				)
				.await?;
		}
		for e in &action.edges {
			ctx.sql()
				.execute(
					"INSERT INTO rel_Edge (src_id, dst_id, weight) VALUES (?, ?, ?)",
					Some(vec![
						BindParam::Integer(e.src),
						BindParam::Integer(e.dst),
						BindParam::Float(e.weight),
					]),
				)
				.await?;
			let payload = edge_payload_json(e.src, e.dst, e.weight);
			ctx.sql()
				.execute(
					"INSERT INTO __lb_changelog (gen, table_name, op, pk, dst_pk, payload_json) VALUES (?, 'rel_Edge', 'upsert', ?, ?, ?)",
					Some(vec![
						BindParam::Integer(generation as i64),
						BindParam::Integer(e.src),
						BindParam::Integer(e.dst),
						BindParam::Text(payload),
					]),
				)
				.await?;
		}
		Ok(generation)
	}
}

impl Handler<SwapClusters> for GraphPartition {
	async fn handle(self: Arc<Self>, ctx: Ctx<Self>, action: SwapClusters) -> Result<u64> {
		let (mut vertices, _) = load_graph(&ctx).await?;
		let mut changed = Vec::with_capacity(action.swaps.len());
		for (id, new_cluster) in action.swaps {
			if let Some(v) = vertices.iter_mut().find(|v| v.id == id)
				&& v.cluster != new_cluster
			{
				v.cluster = new_cluster;
				changed.push(id);
			}
		}
		persist_vertices(&ctx, &vertices, &changed).await
	}
}

impl Handler<RunKCore> for GraphPartition {
	async fn handle(self: Arc<Self>, ctx: Ctx<Self>, action: RunKCore) -> Result<AlgoReport> {
		let (mut vertices, edges) = load_graph(&ctx).await?;
		let (supersteps, changed) = algorithm::compute_kcore(&mut vertices, &edges, action.k);
		let write_gen = persist_vertices(&ctx, &vertices, &changed).await?;
		Ok(AlgoReport {
			supersteps,
			changed_vertices: changed.len(),
			write_gen,
		})
	}
}

impl Handler<RunWcc> for GraphPartition {
	async fn handle(self: Arc<Self>, ctx: Ctx<Self>, _action: RunWcc) -> Result<AlgoReport> {
		let (mut vertices, edges) = load_graph(&ctx).await?;
		let (supersteps, changed) = algorithm::compute_wcc(&mut vertices, &edges);
		let write_gen = persist_vertices(&ctx, &vertices, &changed).await?;
		Ok(AlgoReport {
			supersteps,
			changed_vertices: changed.len(),
			write_gen,
		})
	}
}

impl Handler<SyncCsr> for GraphPartition {
	async fn handle(
		self: Arc<Self>,
		ctx: Ctx<Self>,
		action: SyncCsr,
	) -> Result<CypherSyncResult> {
		ctx.cypher().sync(action.mode).await
	}
}

impl Handler<QueryCypher> for GraphPartition {
	async fn handle(
		self: Arc<Self>,
		ctx: Ctx<Self>,
		action: QueryCypher,
	) -> Result<CypherQueryResult> {
		ctx.cypher()
			.query_with_opts(action.query, action.params, Vec::new(), action.min_generation)
			.await
	}
}

impl Handler<PartitionStats> for GraphPartition {
	async fn handle(
		self: Arc<Self>,
		ctx: Ctx<Self>,
		_action: PartitionStats,
	) -> Result<PartitionStats> {
		let v_res = ctx
			.sql()
			.query("SELECT COUNT(*) FROM node_Vertex", None)
			.await?;
		let e_res = ctx
			.sql()
			.query("SELECT COUNT(*) FROM rel_Edge", None)
			.await?;
		let s_res = ctx
			.sql()
			.query(
				"SELECT write_gen, dirty_rows FROM __lb_sync_state WHERE id = 1",
				None,
			)
			.await?;
		let as_u64 = |val: Option<&ColumnValue>| match val {
			Some(ColumnValue::Integer(n)) => (*n).max(0) as u64,
			_ => 0,
		};
		Ok(PartitionStats {
			vertex_count: as_u64(v_res.rows.first().and_then(|r| r.first())),
			edge_count: as_u64(e_res.rows.first().and_then(|r| r.first())),
			write_gen: as_u64(s_res.rows.first().and_then(|r| r.first())),
			dirty_rows: as_u64(s_res.rows.first().and_then(|r| r.get(1))),
		})
	}
}

pub fn registry() -> Registry {
	let mut registry = Registry::new();
	registry.register_actor::<GraphPartition>(ACTOR_NAME);
	registry
}
