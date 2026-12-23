# ladybug-graph (Rivet v3)

A Rivet v3 graph partition example using:

- **Depot-backed SQLite (`ctx.sql()`)** as the sole durable source of truth for mutable graph
  state, node swaps / cluster reordering, and iterative k-core / WCC algorithms.
- **1:1 co-located LadybugDB CSR (`ctx.cypher()`)** managed directly by `pegboard-envoy`'s
  per-actor `Lane` (behind `feature = "ladybug"`), synced via `ladybug-embedded` (native
  `CALL sqlite_sync` / embedded delta applier / full CSR rebuild + atomic swap).

No `universaldb` and no standalone single-writer `ladybug-server` process are needed.

## Tests

```sh
cargo test --release -p example-ladybug-graph
```
