# LadybugDB on Rivet v3 — Architecture

![LadybugDB on Rivet v3 Architecture](./ladybug-v3-architecture.png)

## Why Rearchitect from v2 to v3

In Rivet v2, the experimental LadybugDB integration lived as a `universaldb` driver alongside a
single-writer `ladybug-server` process. Rivet v3 replaces `universaldb` with **Depot**
(replicated, hash-partitioned storage tablets) and makes **per-actor SQLite** first-class via
`pegboard-envoy`'s `Lane` and `ActorDatabaseVolume`.

Rather than forcing a fragile v2 rebase, the `ladybug-v3` design reuses Rivet v3's native storage,
fencing, routing, and placement machinery directly:

- **SQLite (`ctx.sql()`)** is the durable OLTP source of truth — ideal for graph algorithms that
  mutate attributes, swap vertices between partitions, and rewrite adjacency lists.
- **LadybugDB CSR (`ctx.cypher()`)** is a **1:1 derived columnar CSR cache** co-located on the
  same host as the actor's `pegboard-envoy` `Lane`, serving fast Cypher analytical queries.
- **Depot (`placement.rs`)** balances replicas and maintainers by real workload policy
  (`SizeBytes`, `RowCount`, `Qps`, or `Weighted`) rather than hash-range width alone.

---

## Components

| Crate / Path | Role |
| --- | --- |
| `engine/packages/ladybug-embedded` | Embedded LadybugDB (`lbug 0.24.0`) CSR session manager, `LadybugPool`, `node_*`/`rel_*` schema conventions, and hybrid `SyncEngine`. |
| `engine/sdks/rust/envoy-protocol` (`v15.bare`) | Wire protocol adding `ToRivetCypherQueryRequest`, `ToRivetCypherSyncRequest`, `ToEnvoyCypherQueryResponse`, and `ToEnvoyCypherSyncResponse`. |
| `engine/sdks/rust/envoy-client` | Reuses `RemoteSqliteRequest`/`RemoteSqliteResponse` for session-affine Cypher/Sync dispatch (`EnvoyHandle::cypher_query`, `cypher_sync`). |
| `engine/packages/pegboard-envoy` (`feature = "ladybug"`) | Binds a 1:1 `ladybug_embedded::Session` directly to each actor's SQLite `Lane`, tracking `sqlite_commit_gen` on every durable write commit and sharing `OwnedEpoch`, volume fences, and idle expiry. |
| `rivetkit-rust` (`rivetkit-core`, `rivetkit`) | Exposes `ctx.cypher()` (`query`, `query_with_opts`, `sync`) alongside `ctx.sql()`. |
| `engine/packages/config` & `depot-worker` | Adds `TabletLoadPolicy`, `TabletLoadMetrics`, hysteresis damping, and policy-triggered splits directly to `tablet_coordinator_machine/placement.rs`. |
| `examples/ladybug-graph` | Rivet v3 `GraphPartition` actor (`SeedGraph`, `SwapClusters`, `RunKCore`, `RunWcc`, `SyncCsr`, `QueryCypher`, `PartitionStats`) + runnable 3-partition demo. |

---

## 1:1 SQLite ↔ LadybugDB Sync Lifecycle

Each actor follows the `ladybug-memory-rs` / `extension/sqlite` table conventions:

- **`node_<Label>`** maps 1:1 to LadybugDB `NODE TABLE <Label>` (no extra bookkeeping columns).
- **`rel_<Type>`** maps 1:1 to LadybugDB `REL TABLE <Type>` (`src_id`, `dst_id` foreign keys).
- Unprefixed side tables (`__lb_sync_state`, `__lb_changelog`) stay SQLite-only.

On every SQLite write commit, `pegboard-envoy` increments `Actor::sqlite_commit_gen`. When
`ctx.cypher().sync(mode)` is called — or lazily when `ctx.cypher().query(...)` observes
`synced_gen < sqlite_commit_gen` — `SyncEngine` picks the best path:

1. **Native `sqlite` extension (`CALL sqlite_sync`)** when a local POSIX WAL SQLite file is present.
2. **Embedded Rust delta applier** reading `__lb_changelog` past `synced_gen` (edge deletes → node
   upserts/deletes → edge upserts inside a LadybugDB transaction).
3. **Full CSR rebuild + atomic swap** on cold start, `ForceRebuild`, or when
   `dirty_rows / max(total_rows, 1) > rebuild_churn_threshold`, swapping `<actor>/<ts>.lbdb.rebuild.tmp`
   into place and stamping the `.gen` sidecar.

Because `.lbdb` is strictly derived from Depot-backed SQLite, host loss or actor migration simply
opens the actor's `ActorDatabaseVolume` on the new host and rebuilds `<actor>/<ts>.lbdb`.

### Same-Host Cross-Partition Queries

Co-located sibling partitions on the same host can be queried together via LadybugDB's native
attach syntax:

```cypher
ATTACH '/path/to/p1.lbdb' AS p1 (dbtype lbug);
MATCH (v:p1.Vertex) RETURN v.id, v.cluster, v.active ORDER BY v.id;
```

> **Note (`lbug 0.24.0`):** `ATTACH` expects `dbtype lbug` (not `ladybug`), and `QueryResult::next()`
> returns `Option<Result<Vec<Value>, ConversionError>>`.

---

## Policy-Driven Balancing in Depot (`placement.rs`)

`TabletBalancingConfig` adds:

- `load_policy`: `HashWidth` (default, unchanged behavior) | `SizeBytes` | `RowCount` | `Qps` |
  `Weighted { replica_size_weight, replica_rows_weight, maintainer_qps_weight, maintainer_rows_weight, maintainer_size_weight }`.
- `min_rebalance_improvement_ppm`: exact `BigInt` hysteresis threshold preventing oscillation on
  noisy QPS.
- `load_metrics_staleness_ms`: drops stale maintainer metric reports.
- `split_size_bytes`, `split_row_count`, `split_qps`, `max_tablets`: trigger `Action::Split` on hot
  tablets even when `projected_tablets >= desired_tablets`.

`Search::loads` already separates replica load (`.0`, weighted by storage) from maintainer load
(`.1`, weighted by compute/IO), minimizing `sum(load^2 / capacity)` with exact `BigInt` arithmetic.

---

## Running the 3-Partition Demo

```sh
# Build release binary
./scripts/run-ladybug-3partition-demo.sh build

# Optional: start 3 local rivet-engine instances on ports 6420, 6421, 6422
./scripts/run-ladybug-3partition-demo.sh start-engines

# Run algorithm-driven 3-partition demos (WCC migrates connected vertices & rewires edges)
./scripts/run-ladybug-3partition-demo.sh wcc
./scripts/run-ladybug-3partition-demo.sh kcore 2
```

All builds use `--release` to conserve disk space, and `pegboard-envoy` gates `ladybug-embedded`
behind `--features ladybug` so default Rivet builds do not pull in `lbug`.
