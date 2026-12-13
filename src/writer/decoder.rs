// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! OTLP protobuf or JSON into [`Span`]. Both paths must decode the same export identically.

use crate::writer::otlp::{hex, AnyValue, Span, SpanEvent};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value as J};
use std::collections::HashMap;

mod json;

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("malformed JSON: {0}")]
    Json(#[from] sonic_rs::Error),
    #[error("{0}")]
    Malformed(String),
    #[error("malformed protobuf: {0}")]
    Protobuf(#[from] prost::DecodeError),
    #[error("unsupported content type: {0}")]
    UnsupportedContentType(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    Protobuf,
    Json,
}

impl Encoding {
    /// Parameters and case are ignored.
    pub fn from_content_type(ct: &str) -> Result<Self, DecodeError> {
        let base = ct
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        match base.as_str() {
            "application/x-protobuf" | "application/protobuf" => Ok(Encoding::Protobuf),
            "application/json" => Ok(Encoding::Json),
            other => Err(DecodeError::UnsupportedContentType(other.to_string())),
        }
    }
}

pub fn decode(body: &[u8], encoding: Encoding) -> Result<Vec<Span>, DecodeError> {
    match encoding {
        Encoding::Json => decode_json(body),
        Encoding::Protobuf => decode_protobuf(body),
    }
}

/// The spec parses hex case-insensitively, so JSON and protobuf agree on identity.
fn normalize_id(v: String) -> String {
    v.to_ascii_lowercase()
}

fn validate_hex_id(
    value: &str,
    bytes: usize,
    name: &str,
    optional: bool,
) -> Result<(), DecodeError> {
    if optional && value.is_empty() {
        return Ok(());
    }
    if value.len() != bytes * 2
        || !value.bytes().all(|b| b.is_ascii_hexdigit())
        || value.bytes().all(|b| b == b'0')
    {
        return Err(DecodeError::Malformed(format!(
            "invalid {name}: expected a nonzero {bytes}-byte ID encoded as hexadecimal"
        )));
    }
    Ok(())
}

/// sonic_rs and `any_value` recurse per level. A safety cap, roughly in line with
/// prost's recursion limit of 100; release fits it in tokio's 2 MiB worker stack.
const MAX_JSON_DEPTH: usize = 128;

/// Unoptimised frames are far larger: a debug build overflows 2 MiB at ~33 levels.
pub const DEBUG_WORKER_STACK_BYTES: usize = 8 << 20;

fn check_depth(body: &[u8]) -> Result<(), DecodeError> {
    let (mut depth, mut in_str, mut escaped) = (0usize, false, false);
    for &b in body {
        if in_str {
            match (escaped, b) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_str = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => in_str = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > MAX_JSON_DEPTH {
                    return Err(DecodeError::Malformed(format!(
                        "JSON nested deeper than {MAX_JSON_DEPTH} levels"
                    )));
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    Ok(())
}

/// A span missing a trace or span id fails the batch.
pub fn decode_json(body: &[u8]) -> Result<Vec<Span>, DecodeError> {
    check_depth(body)?;
    let root: J = sonic_rs::from_slice(body)?;
    json::validate(&root)?;
    let resource_spans = match root.get("resourceSpans").filter(|v| !v.is_null()) {
        Some(v) if v.is_array() => v.as_array().expect("checked"),
        None => return Ok(Vec::new()),
        Some(_) => {
            return Err(DecodeError::Malformed(
                "resourceSpans is not an array".into(),
            ))
        }
    };

    let mut out = Vec::new();
    for rs in resource_spans {
        let resource_attributes = std::sync::Arc::new(
            rs.get("resource")
                .and_then(|r| r.get("attributes"))
                .map(attributes)
                .unwrap_or_default(),
        );

        let empty: &[J] = &[];
        let scope_spans = rs
            .get("scopeSpans")
            .and_then(|v| v.as_array())
            .map_or(empty, |a| a.as_slice());

        for ss in scope_spans {
            let scope_name = ss
                .get("scope")
                .and_then(|s| s.get("name"))
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            let scope_version = ss
                .get("scope")
                .and_then(|s| s.get("version"))
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            let scope_attributes = std::sync::Arc::new(
                ss.get("scope")
                    .and_then(|s| s.get("attributes"))
                    .map(attributes)
                    .unwrap_or_default(),
            );

            let spans = ss
                .get("spans")
                .and_then(|v| v.as_array())
                .map_or(empty, |a| a.as_slice());

            for s in spans {
                out.push(span(
                    s,
                    &resource_attributes,
                    scope_name.clone(),
                    scope_version.clone(),
                    &scope_attributes,
                )?);
            }
        }
    }
    Ok(out)
}

fn span(
    s: &J,
    resource_attributes: &std::sync::Arc<HashMap<String, AnyValue>>,
    scope_name: Option<String>,
    scope_version: Option<String>,
    scope_attributes: &std::sync::Arc<HashMap<String, AnyValue>>,
) -> Result<Span, DecodeError> {
    let trace_id = normalize_id(required_str(s, "traceId")?);
    let span_id = normalize_id(required_str(s, "spanId")?);
    let parent_span_id = normalize_id(
        s.get("parentSpanId")
            .and_then(J::as_str)
            .unwrap_or("")
            .to_string(),
    );
    validate_hex_id(&trace_id, 16, "traceId", false)?;
    validate_hex_id(&span_id, 8, "spanId", false)?;
    validate_hex_id(&parent_span_id, 8, "parentSpanId", true)?;

    let status = s.get("status");
    Ok(Span {
        trace_id,
        span_id,
        // Normalised like the other ids, or tree joins miss.
        parent_span_id,
        name: s
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        start_time_unix_nano: u64_field(s, "startTimeUnixNano"),
        end_time_unix_nano: u64_field(s, "endTimeUnixNano"),
        attributes: s.get("attributes").map(attributes).unwrap_or_default(),
        status_code: status
            .filter(|st| st.is_object())
            .map(|st| st.get("code").and_then(json::integer).unwrap_or(0) as i32),
        status_message: status
            .and_then(|st| st.get("message"))
            .and_then(|v| v.as_str())
            .filter(|v| !v.is_empty())
            .map(str::to_string),
        resource_attributes: resource_attributes.clone(),
        scope_name,
        scope_version,
        scope_attributes: scope_attributes.clone(),
        events: s
            .get("events")
            .and_then(J::as_array)
            .into_iter()
            .flatten()
            .map(|e| SpanEvent {
                time_unix_nano: u64_field(e, "timeUnixNano"),
                name: e.get("name").and_then(J::as_str).unwrap_or("").to_string(),
                attributes: e.get("attributes").map(attributes).unwrap_or_default(),
                dropped_attributes_count: e
                    .get("droppedAttributesCount")
                    .and_then(json::integer)
                    .and_then(|v| v.try_into().ok())
                    .unwrap_or(0),
            })
            .collect(),
    })
}

fn required_str(s: &J, key: &str) -> Result<String, DecodeError> {
    match s.get(key).and_then(|v| v.as_str()) {
        Some(v) if !v.is_empty() => Ok(v.to_string()),
        _ => Err(DecodeError::Malformed(format!("span is missing {key}"))),
    }
}

/// 64-bit integers arrive as strings in OTLP/JSON; accept both.
fn u64_field(s: &J, key: &str) -> u64 {
    s.get(key)
        .and_then(json::integer)
        .and_then(|v| v.try_into().ok())
        .unwrap_or(0)
}

/// Empty AnyValues have no column representation.
fn attributes(v: &J) -> HashMap<String, AnyValue> {
    let Some(items) = v.as_array() else {
        return HashMap::new();
    };
    let mut out = HashMap::with_capacity(items.len());
    for item in items {
        let Some(key) = item.get("key").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(value) = item.get("value").and_then(any_value) else {
            continue;
        };
        if key.is_empty() {
            continue;
        }
        out.insert(key.to_string(), value);
    }
    out
}

fn any_value(v: &J) -> Option<AnyValue> {
    if let Some(s) = v.get("stringValue").and_then(J::as_str) {
        return Some(AnyValue::Str(s.to_string()));
    }
    if let Some(b) = v.get("boolValue").and_then(J::as_bool) {
        return Some(AnyValue::Bool(b));
    }
    if let Some(i) = v.get("intValue") {
        if !i.is_null() {
            return json::integer(i)
                .and_then(|n| n.try_into().ok())
                .map(AnyValue::Int);
        }
    }
    if let Some(d) = v.get("doubleValue").and_then(json::double) {
        return Some(AnyValue::Double(d));
    }
    if let Some(b) = v.get("bytesValue").and_then(|v| v.as_str()) {
        return json::decode_bytes(b).ok().map(AnyValue::Bytes);
    }
    if let Some(array) = v.get("arrayValue").filter(|a| a.is_object()) {
        let items = array.get("values").and_then(J::as_array);
        return Some(AnyValue::Array(
            items.into_iter().flatten().filter_map(any_value).collect(),
        ));
    }
    if let Some(list) = v.get("kvlistValue").filter(|v| v.is_object()) {
        let kvs = list
            .get("values")
            .and_then(J::as_array)
            .into_iter()
            .flatten()
            .filter_map(|item| {
                let k = item.get("key").and_then(|v| v.as_str())?;
                let v = item.get("value").and_then(any_value)?;
                Some((k.to_string(), v))
            })
            .collect();
        return Some(AnyValue::KvList(kvs));
    }
    None
}

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as PbValue, AnyValue as PbAnyValue, KeyValue as PbKeyValue,
};
use prost::Message;

pub fn decode_protobuf(body: &[u8]) -> Result<Vec<Span>, DecodeError> {
    convert_export(ExportTraceServiceRequest::decode(body)?)
}

/// The gRPC service hands over the decoded message, so it shares this and not a re-encode.
pub fn convert_export(req: ExportTraceServiceRequest) -> Result<Vec<Span>, DecodeError> {
    let mut out = Vec::new();
    for rs in req.resource_spans {
        let resource_attributes = std::sync::Arc::new(
            rs.resource
                .map(|r| pb_attributes(r.attributes))
                .unwrap_or_default(),
        );

        for ss in rs.scope_spans {
            let (scope_name, scope_version, scope_attributes) = match ss.scope {
                Some(s) => (
                    (!s.name.is_empty()).then_some(s.name),
                    (!s.version.is_empty()).then_some(s.version),
                    pb_attributes(s.attributes),
                ),
                None => (None, None, HashMap::new()),
            };
            let scope_attributes = std::sync::Arc::new(scope_attributes);

            for s in ss.spans {
                // Hex-encoded to match JSON.
                let trace_id = hex(&s.trace_id);
                let span_id = hex(&s.span_id);
                if trace_id.is_empty() {
                    return Err(DecodeError::Malformed("span is missing traceId".into()));
                }
                if span_id.is_empty() {
                    return Err(DecodeError::Malformed("span is missing spanId".into()));
                }
                validate_hex_id(&trace_id, 16, "traceId", false)?;
                validate_hex_id(&span_id, 8, "spanId", false)?;
                let parent_span_id = hex(&s.parent_span_id);
                validate_hex_id(&parent_span_id, 8, "parentSpanId", true)?;
                for link in &s.links {
                    validate_hex_id(&hex(&link.trace_id), 16, "link.traceId", false)?;
                    validate_hex_id(&hex(&link.span_id), 8, "link.spanId", false)?;
                }

                out.push(Span {
                    trace_id,
                    span_id,
                    parent_span_id,
                    name: s.name,
                    start_time_unix_nano: s.start_time_unix_nano,
                    end_time_unix_nano: s.end_time_unix_nano,
                    attributes: pb_attributes(s.attributes),
                    status_code: s.status.as_ref().map(|st| st.code),
                    status_message: s
                        .status
                        .filter(|st| !st.message.is_empty())
                        .map(|st| st.message),
                    resource_attributes: resource_attributes.clone(),
                    scope_name: scope_name.clone(),
                    scope_version: scope_version.clone(),
                    scope_attributes: scope_attributes.clone(),
                    events: s
                        .events
                        .into_iter()
                        .map(|e| SpanEvent {
                            time_unix_nano: e.time_unix_nano,
                            name: e.name,
                            attributes: pb_attributes(e.attributes),
                            dropped_attributes_count: e.dropped_attributes_count,
                        })
                        .collect(),
                });
            }
        }
    }
    Ok(out)
}

fn pb_attributes(kvs: Vec<PbKeyValue>) -> HashMap<String, AnyValue> {
    let mut out = HashMap::with_capacity(kvs.len());
    for kv in kvs {
        if kv.key.is_empty() {
            continue;
        }
        if let Some(v) = kv.value.and_then(pb_any_value) {
            out.insert(kv.key, v);
        }
    }
    out
}

fn pb_any_value(v: PbAnyValue) -> Option<AnyValue> {
    Some(match v.value? {
        PbValue::StringValue(s) => AnyValue::Str(s),
        PbValue::BoolValue(b) => AnyValue::Bool(b),
        PbValue::IntValue(i) => AnyValue::Int(i),
        PbValue::DoubleValue(d) => AnyValue::Double(d),
        PbValue::BytesValue(b) => AnyValue::Bytes(b),
        PbValue::ArrayValue(a) => {
            AnyValue::Array(a.values.into_iter().filter_map(pb_any_value).collect())
        }
        PbValue::KvlistValue(kv) => AnyValue::KvList(
            kv.values
                .into_iter()
                .filter_map(|e| Some((e.key, pb_any_value(e.value?)?)))
                .collect(),
        ),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protobuf_attributes_reuse_owned_nested_allocations() {
        use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};

        let key = String::from("payload");
        let nested_key = String::from("content");
        let text = String::from("model output");
        let bytes = vec![1, 2, 3, 4];
        let pointers = (
            key.as_ptr(),
            nested_key.as_ptr(),
            text.as_ptr(),
            bytes.as_ptr(),
        );
        let attributes = pb_attributes(vec![PbKeyValue {
            key,
            value: Some(PbAnyValue {
                value: Some(PbValue::KvlistValue(KeyValueList {
                    values: vec![PbKeyValue {
                        key: nested_key,
                        value: Some(PbAnyValue {
                            value: Some(PbValue::ArrayValue(ArrayValue {
                                values: vec![
                                    PbAnyValue {
                                        value: Some(PbValue::StringValue(text)),
                                    },
                                    PbAnyValue {
                                        value: Some(PbValue::BytesValue(bytes)),
                                    },
                                    PbAnyValue { value: None },
                                ],
                            })),
                        }),
                        ..Default::default()
                    }],
                })),
            }),
            ..Default::default()
        }]);
        let (key, AnyValue::KvList(entries)) = attributes.get_key_value("payload").unwrap() else {
            panic!("expected nested key-value list");
        };
        let AnyValue::Array(values) = &entries[0].1 else {
            panic!("expected array")
        };
        let [AnyValue::Str(text), AnyValue::Bytes(bytes)] = values.as_slice() else {
            panic!("expected string and bytes, with missing values omitted");
        };
        assert_eq!(text, "model output");
        assert_eq!(bytes, &[1, 2, 3, 4]);
        assert_eq!(
            (
                key.as_ptr(),
                entries[0].0.as_ptr(),
                text.as_ptr(),
                bytes.as_ptr()
            ),
            pointers
        );
    }

    #[test]
    fn deeply_nested_json_is_rejected_not_a_stack_overflow() {
        let body = format!(r#"{{"resourceSpans":{}"#, "[".repeat(10_000));
        let err = decode_json(body.as_bytes()).expect_err("must reject");
        assert!(err.to_string().contains("nested deeper"), "{err}");
    }

    #[test]
    fn brackets_inside_strings_do_not_count() {
        let deep = format!(r#"{{"k":"\"{}"}}"#, "[".repeat(1_000));
        assert!(check_depth(deep.as_bytes()).is_ok());
    }

    #[test]
    fn a_body_at_the_depth_limit_decodes_on_a_worker_stack() {
        let span = |junk: &str| {
            format!(
                r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"0102030405060708","name":"x","startTimeUnixNano":"1","endTimeUnixNano":"2","junk":{junk}}}]}}]}}]}}"#
            )
        };
        let deepest = (1..MAX_JSON_DEPTH)
            .rev()
            .map(|n| span(&format!("{}{}", "[".repeat(n), "]".repeat(n))))
            .find(|b| check_depth(b.as_bytes()).is_ok())
            .unwrap();
        let stack = if cfg!(debug_assertions) {
            DEBUG_WORKER_STACK_BYTES
        } else {
            2 << 20
        };
        let decoded = std::thread::Builder::new()
            .stack_size(stack)
            .spawn(move || decode_json(deepest.as_bytes()).map(|s| s.len()))
            .unwrap()
            .join()
            .expect("no stack overflow");
        assert_eq!(decoded.unwrap(), 1);
    }

    #[test]
    fn depth_at_the_limit_is_accepted() {
        let ok = format!(
            "{}{}",
            "[".repeat(MAX_JSON_DEPTH),
            "]".repeat(MAX_JSON_DEPTH)
        );
        assert!(check_depth(ok.as_bytes()).is_ok());
        let over = format!("[{ok}]");
        assert!(check_depth(over.as_bytes()).is_err());
    }
}
