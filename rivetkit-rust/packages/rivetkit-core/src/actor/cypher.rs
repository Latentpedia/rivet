//! Actor-facing Cypher (LadybugDB CSR) client routed through the actor's `pegboard-envoy` lane.

use anyhow::{Result, bail};
use rivet_envoy_client::{handle::EnvoyHandle, protocol};
use serde::{Deserialize, Serialize};

use super::context::ActorContext;

/// Typed Cypher parameter / result cell.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum CypherValue {
	Null,
	Bool(bool),
	Int64(i64),
	Double(f64),
	String(String),
}

impl CypherValue {
	fn to_wire(&self) -> protocol::CypherValue {
		match self {
			Self::Null => protocol::CypherValue::CypherNull,
			Self::Bool(value) => protocol::CypherValue::CypherBool(protocol::CypherBool { value: *value }),
			Self::Int64(value) => {
				protocol::CypherValue::CypherInt64(protocol::CypherInt64 { value: *value })
			}
			Self::Double(value) => {
				protocol::CypherValue::CypherDouble(protocol::CypherDouble { value: *value })
			}
			Self::String(value) => {
				protocol::CypherValue::CypherString(protocol::CypherString {
					value: value.clone().into(),
				})
			}
		}
	}

	fn from_wire(v: protocol::CypherValue) -> Self {
		match v {
			protocol::CypherValue::CypherNull => Self::Null,
			protocol::CypherValue::CypherBool(b) => Self::Bool(b.value),
			protocol::CypherValue::CypherInt64(i) => Self::Int64(i.value),
			protocol::CypherValue::CypherDouble(d) => Self::Double(d.value),
			protocol::CypherValue::CypherString(s) => Self::String(s.value.to_string()),
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CypherSyncMode {
	#[default]
	Auto,
	Incremental,
	ForceRebuild,
}

impl CypherSyncMode {
	fn to_wire(self) -> protocol::CypherSyncMode {
		match self {
			Self::Auto => protocol::CypherSyncMode::Auto,
			Self::Incremental => protocol::CypherSyncMode::Incremental,
			Self::ForceRebuild => protocol::CypherSyncMode::ForceRebuild,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CypherQueryResult {
	pub columns: Vec<String>,
	pub rows: Vec<Vec<CypherValue>>,
	pub synced_gen: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CypherSyncResult {
	pub tables_synced: u64,
	pub rows_upserted: u64,
	pub rows_deleted: u64,
	pub synced_gen: u64,
	pub rebuilt: bool,
	pub via: String,
}

/// Handle for querying and syncing this actor's co-located 1:1 LadybugDB CSR projection.
#[derive(Clone)]
pub struct CypherDb<'a> {
	ctx: &'a ActorContext,
}

impl<'a> CypherDb<'a> {
	pub(crate) fn new(ctx: &'a ActorContext) -> Self {
		Self { ctx }
	}

	fn route(&self) -> Result<(EnvoyHandle, String, u32)> {
		let handle = self
			.ctx
			.0
			.schedule_envoy_handle
			.lock()
			.clone()
			.ok_or_else(|| anyhow::anyhow!("cypher requires an attached envoy handle"))?;
		let generation = self
			.ctx
			.0
			.schedule_generation
			.lock()
			.ok_or_else(|| anyhow::anyhow!("cypher requires an active actor generation"))?;
		Ok((handle, self.ctx.actor_id().to_string(), generation))
	}

	/// Runs a parameterized Cypher query against this actor's co-located `.lbdb` CSR cache.
	/// The engine automatically syncs when the cache lags behind the latest SQLite commit.
	pub async fn query(
		&self,
		cypher: impl Into<String>,
		params: Vec<(impl Into<String>, CypherValue)>,
	) -> Result<CypherQueryResult> {
		self.query_with_opts(cypher, params, Vec::new(), None).await
	}

	/// Runs a parameterized Cypher query with optional same-host sibling `ATTACH` aliases and an
	/// explicit minimum SQLite commit generation watermark (`None` = read-your-writes).
	pub async fn query_with_opts(
		&self,
		cypher: impl Into<String>,
		params: Vec<(impl Into<String>, CypherValue)>,
		attach: Vec<(String, String)>,
		min_generation: Option<u64>,
	) -> Result<CypherQueryResult> {
		let (handle, actor_id, generation) = self.route()?;
		let response = handle
			.cypher_query(protocol::CypherQueryRequest {
				actor_id: actor_id.into(),
				generation,
				query: cypher.into().into(),
				params: params
					.into_iter()
					.map(|(name, value)| protocol::CypherParam {
						name: name.into().into(),
						value: value.to_wire(),
					})
					.collect(),
				attach: attach
					.into_iter()
					.map(|(alias, actor_id)| protocol::CypherAttachedPartition {
						alias: alias.into(),
						actor_id: actor_id.into(),
					})
					.collect(),
				min_generation,
			})
			.await?;
		match response {
			protocol::CypherQueryResponse::CypherQueryOk(ok) => Ok(CypherQueryResult {
				columns: ok.columns.into_iter().map(|c| c.to_string()).collect(),
				rows: ok
					.rows
					.into_iter()
					.map(|row| row.into_iter().map(CypherValue::from_wire).collect())
					.collect(),
				synced_gen: ok.synced_gen,
			}),
			protocol::CypherQueryResponse::CypherErrorResponse(err) => {
				bail!("{}.{}: {}", err.group, err.code, err.message)
			}
		}
	}

	/// Explicitly synchronizes this actor's co-located `.lbdb` CSR cache from SQLite.
	pub async fn sync(&self, mode: CypherSyncMode) -> Result<CypherSyncResult> {
		let (handle, actor_id, generation) = self.route()?;
		let response = handle
			.cypher_sync(protocol::CypherSyncRequest {
				actor_id: actor_id.into(),
				generation,
				mode: mode.to_wire(),
			})
			.await?;
		match response {
			protocol::CypherSyncResponse::CypherSyncOk(ok) => Ok(CypherSyncResult {
				tables_synced: ok.tables_synced,
				rows_upserted: ok.rows_upserted,
				rows_deleted: ok.rows_deleted,
				synced_gen: ok.synced_gen,
				rebuilt: ok.rebuilt,
				via: ok.via.to_string(),
			}),
			protocol::CypherSyncResponse::CypherErrorResponse(err) => {
				bail!("{}.{}: {}", err.group, err.code, err.message)
			}
		}
	}
}
