//! Typed value conversions between SQLite cells, Cypher parameters, and `lbug::Value`.

use lbug::Value;
use serde::{Deserialize, Serialize};

/// A typed SQLite cell value streamed from a `SqliteSource`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum SqliteCell {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl SqliteCell {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(v) => Some(*v),
            _ => None,
        }
    }

    pub fn to_cypher_value(&self) -> CypherValue {
        match self {
            Self::Null => CypherValue::Null,
            Self::Integer(v) => CypherValue::Int64(*v),
            Self::Real(v) => CypherValue::Double(*v),
            Self::Text(v) => CypherValue::String(v.clone()),
            Self::Blob(v) => CypherValue::String(format!("0x{}", hex_encode(v))),
        }
    }
}

/// Wire-friendly typed Cypher parameter / result cell.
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
    pub fn to_lbug(&self) -> Value {
        match self {
            Self::Null => Value::Null(lbug::LogicalType::Any),
            Self::Bool(v) => Value::Bool(*v),
            Self::Int64(v) => Value::Int64(*v),
            Self::Double(v) => Value::Double(*v),
            Self::String(v) => Value::String(v.clone()),
        }
    }

    pub fn from_lbug(value: &Value) -> Self {
        match value {
            Value::Null(_) => Self::Null,
            Value::Bool(v) => Self::Bool(*v),
            Value::Int8(v) => Self::Int64(i64::from(*v)),
            Value::Int16(v) => Self::Int64(i64::from(*v)),
            Value::Int32(v) => Self::Int64(i64::from(*v)),
            Value::Int64(v) => Self::Int64(*v),
            Value::UInt8(v) => Self::Int64(i64::from(*v)),
            Value::UInt16(v) => Self::Int64(i64::from(*v)),
            Value::UInt32(v) => Self::Int64(i64::from(*v)),
            Value::UInt64(v) => Self::Int64(*v as i64),
            Value::Float(v) => Self::Double(f64::from(*v)),
            Value::Double(v) => Self::Double(*v),
            Value::String(v) => Self::String(v.clone()),
            other => Self::String(format!("{other}")),
        }
    }

    /// Rough logical byte size used for `max_response_bytes` enforcement.
    pub fn approx_bytes(&self) -> usize {
        match self {
            Self::Null => 4,
            Self::Bool(_) => 1,
            Self::Int64(_) | Self::Double(_) => 8,
            Self::String(s) => s.len(),
        }
    }
}

/// Escapes a string literal for single-quoted Cypher strings.
pub fn cypher_str_lit(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
