//! Stand-in for `rivet_config::config::TabletBalancingConfig`, whose crate does not build
//! for wasm32. The visualization drives the production coordinator in the browser, so
//! the fields and defaults must match the engine config exactly.

use serde::{Deserialize, Serialize};

/// Which metric weights tablet replica and maintainer load during automatic balancing.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TabletLoadPolicy {
	/// Default Rivet behavior: weight replicas and maintainers by 128-bit hash-range width.
	#[default]
	HashWidth,
	/// Weight replicas and maintainers by stored size in bytes.
	SizeBytes,
	/// Weight replicas and maintainers by live row count.
	RowCount,
	/// Weight replicas and maintainers by smoothed queries/ops per second (milli-QPS).
	Qps,
	/// Separate weights for storage (replicas) and compute/IO (maintainers).
	Weighted {
		replica_size_weight: u32,
		replica_rows_weight: u32,
		maintainer_qps_weight: u32,
		maintainer_rows_weight: u32,
		maintainer_size_weight: u32,
	},
}

/// Static tablet placement policy; membership and lease timings remain topology-owned.
#[derive(Debug, Clone)]
pub struct TabletBalancingConfig {
	pub enabled: bool,
	pub tablets_per_core: u32,
	pub destination_stability_ms: u64,
	pub missing_worker_ms: u64,
	pub planned_stop_missing_worker_ms: Option<u64>,
	pub max_disk_probes: u32,
	pub load_policy: TabletLoadPolicy,
	pub min_rebalance_improvement_ppm: u64,
	pub load_metrics_staleness_ms: u64,
	pub split_size_bytes: Option<u64>,
	pub split_row_count: Option<u64>,
	pub split_qps: Option<u64>,
	pub max_tablets: Option<u64>,
}

impl Default for TabletBalancingConfig {
	fn default() -> Self {
		Self {
			enabled: true,
			tablets_per_core: 2,
			destination_stability_ms: 60_000,
			missing_worker_ms: 120_000,
			planned_stop_missing_worker_ms: None,
			max_disk_probes: 4,
			load_policy: TabletLoadPolicy::HashWidth,
			min_rebalance_improvement_ppm: 0,
			load_metrics_staleness_ms: 60_000,
			split_size_bytes: None,
			split_row_count: None,
			split_qps: None,
			max_tablets: None,
		}
	}
}

impl TabletBalancingConfig {
	/// Unit conversion for the CPU capacity advertised by storage workers.
	pub const MILLICORES_PER_CORE: u32 = 1000;

	/// Default grace period for a worker that exited under a durable planned-stop permit before
	/// its replicas are shrunk or treated as gone.
	pub const DEFAULT_PLANNED_STOP_MISSING_WORKER_MS: u64 = 600_000;

	pub fn planned_stop_missing_worker_ms(&self) -> u64 {
		self.planned_stop_missing_worker_ms.unwrap_or_else(|| {
			self.missing_worker_ms
				.max(Self::DEFAULT_PLANNED_STOP_MISSING_WORKER_MS)
		})
	}
}
