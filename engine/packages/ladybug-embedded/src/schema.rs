//! Mapping conventions between SQLite staging tables and native LadybugDB tables.
//!
//! Follows `ladybug-memory-rs` / `extension/sqlite` conventions:
//! - `node_<Label>` maps 1:1 to `NODE TABLE <Label>` (no extra bookkeeping columns).
//! - `rel_<Type>` maps 1:1 to `REL TABLE <Type>` with `src_id` / `dst_id` foreign keys.
//! - Unprefixed tables (`__lb_sync_state`, `__lb_changelog`, `msg_inbox`, ...) are ignored.

use serde::{Deserialize, Serialize};

pub const NODE_PREFIX: &str = "node_";
pub const REL_PREFIX: &str = "rel_";

/// Extracts `<Label>` from a `node_<Label>` SQLite table name.
pub fn discover_node_label(sqlite_table: &str) -> Option<&str> {
    sqlite_table
        .strip_prefix(NODE_PREFIX)
        .filter(|label| !label.is_empty())
}

/// Extracts `<Type>` from a `rel_<Type>` SQLite table name.
pub fn discover_rel_type(sqlite_table: &str) -> Option<&str> {
    sqlite_table
        .strip_prefix(REL_PREFIX)
        .filter(|rel| !rel.is_empty())
}

/// Simplified SQLite column type affinity mapped onto LadybugDB Cypher types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SqliteType {
    Integer,
    Real,
    Text,
    Blob,
}

impl SqliteType {
    pub fn from_declared(decl: &str) -> Self {
        let upper = decl.to_ascii_uppercase();
        if upper.contains("INT") {
            Self::Integer
        } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
            Self::Real
        } else if upper.contains("BLOB") {
            Self::Blob
        } else {
            Self::Text
        }
    }

    pub fn to_cypher_type(self) -> &'static str {
        match self {
            Self::Integer => "INT64",
            Self::Real => "DOUBLE",
            Self::Text | Self::Blob => "STRING",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MappedColumn {
    pub name: String,
    pub sqlite_type: SqliteType,
    pub is_pk: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MappedNodeTable {
    pub sqlite_table: String,
    pub label: String,
    pub pk_column: String,
    pub columns: Vec<MappedColumn>,
}

impl MappedNodeTable {
    /// Generates idempotent `CREATE NODE TABLE IF NOT EXISTS ...` Cypher DDL.
    pub fn create_ddl(&self) -> String {
        let cols: Vec<String> = self
            .columns
            .iter()
            .map(|c| format!("{} {}", c.name, c.sqlite_type.to_cypher_type()))
            .collect();
        format!(
            "CREATE NODE TABLE IF NOT EXISTS {} ({}, PRIMARY KEY ({}))",
            self.label,
            cols.join(", "),
            self.pk_column
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MappedRelTable {
    pub sqlite_table: String,
    pub rel_type: String,
    pub src_label: String,
    pub dst_label: String,
    pub src_column: String,
    pub dst_column: String,
    /// Property columns (excluding `src_column` and `dst_column`).
    pub properties: Vec<MappedColumn>,
}

impl MappedRelTable {
    /// Generates idempotent `CREATE REL TABLE IF NOT EXISTS ...` Cypher DDL.
    pub fn create_ddl(&self) -> String {
        let mut parts = vec![format!("FROM {} TO {}", self.src_label, self.dst_label)];
        for prop in &self.properties {
            parts.push(format!(
                "{} {}",
                prop.name,
                prop.sqlite_type.to_cypher_type()
            ));
        }
        format!(
            "CREATE REL TABLE IF NOT EXISTS {} ({})",
            self.rel_type,
            parts.join(", ")
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MappedTable {
    Node(MappedNodeTable),
    Rel(MappedRelTable),
}
