//! SQLite schema matching `ladybug-embedded` / `ladybug-memory-rs` conventions.
//!
//! - `node_Vertex` maps 1:1 to LadybugDB `NODE TABLE Vertex`.
//! - `rel_Edge` maps 1:1 to LadybugDB `REL TABLE Edge`.
//! - Unprefixed side tables (`__lb_sync_state`, `__lb_changelog`) stay SQLite-only and drive
//!   incremental / CSR-rebuild sync inside `pegboard-envoy`.

use serde::{Deserialize, Serialize};

pub const INIT_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS node_Vertex (
	id INTEGER PRIMARY KEY,
	cluster INTEGER NOT NULL,
	degree INTEGER NOT NULL,
	core INTEGER NOT NULL,
	active INTEGER NOT NULL,
	label TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rel_Edge (
	src_id INTEGER NOT NULL REFERENCES node_Vertex(id),
	dst_id INTEGER NOT NULL REFERENCES node_Vertex(id),
	weight REAL NOT NULL DEFAULT 1.0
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
);
";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VertexInput {
	pub id: i64,
	pub cluster: i64,
	pub label: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EdgeInput {
	pub src: i64,
	pub dst: i64,
	pub weight: f64,
}

/// Encodes a vertex row as `ladybug_embedded::SqliteCell` JSON for `__lb_changelog`.
pub fn vertex_payload_json(
	id: i64,
	cluster: i64,
	degree: i64,
	core: i64,
	active: i64,
	label: &str,
) -> String {
	serde_json::json!([
		{ "type": "integer", "value": id },
		{ "type": "integer", "value": cluster },
		{ "type": "integer", "value": degree },
		{ "type": "integer", "value": core },
		{ "type": "integer", "value": active },
		{ "type": "text", "value": label },
	])
	.to_string()
}

/// Encodes an edge row as `ladybug_embedded::SqliteCell` JSON for `__lb_changelog`.
pub fn edge_payload_json(src: i64, dst: i64, weight: f64) -> String {
	serde_json::json!([
		{ "type": "integer", "value": src },
		{ "type": "integer", "value": dst },
		{ "type": "real", "value": weight },
	])
	.to_string()
}
