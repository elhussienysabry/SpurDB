// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The OTLP subset we decode into, populated by both wire encodings.

use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub enum AnyValue {
    Str(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Array(Vec<AnyValue>),
    KvList(Vec<(String, AnyValue)>),
    Bytes(Vec<u8>),
}

impl AnyValue {
    /// Arrays and kvlists become JSON.
    pub fn as_column_string(&self) -> String {
        match self {
            AnyValue::Str(s) => s.clone(),
            AnyValue::Bool(b) => b.to_string(),
            AnyValue::Int(i) => i.to_string(),
            AnyValue::Double(d) => d.to_string(),
            AnyValue::Bytes(b) => hex(b),
            AnyValue::Array(_) | AnyValue::KvList(_) => self.to_json().to_string(),
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            AnyValue::Int(i) => Some(*i),
            // OTLP/JSON encodes int64 as a string.
            AnyValue::Str(s) => s.parse().ok(),
            AnyValue::Double(d) => Some(*d as i64),
            _ => None,
        }
    }

    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::Value as J;
        match self {
            AnyValue::Str(s) => J::String(s.clone()),
            AnyValue::Bool(b) => J::Bool(*b),
            AnyValue::Int(i) => J::Number((*i).into()),
            AnyValue::Double(d) => serde_json::Number::from_f64(*d)
                .map(J::Number)
                .unwrap_or(J::Null),
            AnyValue::Bytes(b) => J::String(hex(b)),
            AnyValue::Array(items) => J::Array(items.iter().map(|v| v.to_json()).collect()),
            AnyValue::KvList(kvs) => {
                J::Object(kvs.iter().map(|(k, v)| (k.clone(), v.to_json())).collect())
            }
        }
    }
}

/// Keys are client-controlled, so the hasher stays randomly seeded; SipHash was too slow here.
pub type Attrs = HashMap<String, AnyValue, ahash::RandomState>;

#[derive(Debug, Clone, Default)]
pub struct Span {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub name: String,
    pub start_time_unix_nano: u64,
    pub end_time_unix_nano: u64,
    pub attributes: Attrs,
    pub status_code: Option<i32>,
    pub status_message: Option<String>,
    pub resource_attributes: Arc<Attrs>,
    pub scope_name: Option<String>,
    pub scope_version: Option<String>,
    pub scope_attributes: Arc<Attrs>,
    pub events: Vec<SpanEvent>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SpanEvent {
    pub time_unix_nano: u64,
    pub name: String,
    pub attributes: Attrs,
    pub dropped_attributes_count: u32,
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_encodes_lowercase_fixed_width() {
        assert_eq!(hex(&[0x00, 0x0f, 0xff]), "000fff");
        assert_eq!(hex(&[]), "");
    }

    #[test]
    fn otlp_json_int64_arrives_as_string() {
        assert_eq!(AnyValue::Str("12".into()).as_i64(), Some(12));
        assert_eq!(AnyValue::Int(12).as_i64(), Some(12));
        assert_eq!(AnyValue::Str("not a number".into()).as_i64(), None);
    }

    #[test]
    fn structured_attributes_render_as_json() {
        let v = AnyValue::Array(vec![AnyValue::Str("a".into()), AnyValue::Int(2)]);
        assert_eq!(v.as_column_string(), r#"["a",2]"#);
    }
}
