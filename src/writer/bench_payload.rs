// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Synthetic OTLP export payloads for the no-loss replay and soak tests.

/// Varied so it compresses like real text.
pub fn filler(bytes: usize, salt: usize) -> String {
    const WORDS: [&str; 12] = [
        "the",
        "model",
        "returned",
        "a",
        "completion",
        "about",
        "observability",
        "traces",
        "spans",
        "latency",
        "tokens",
        "cost",
    ];
    if bytes == 0 {
        return String::new();
    }
    let mut out = String::with_capacity(bytes + 16);
    let mut i = salt;
    while out.len() < bytes {
        out.push_str(WORDS[i % WORDS.len()]);
        if i.is_multiple_of(7) {
            out.push(' ');
            out.push_str(&i.to_string());
        }
        out.push(' ');
        i += 1;
    }
    out.truncate(bytes);
    // Interpolated into a JSON string: no trailing backslash or control byte.
    out.retain(|c| c.is_ascii_alphanumeric() || c == ' ');
    out
}

pub fn export_body(agent: usize, seq: u64, batch_size: usize, field_bytes: usize) -> String {
    let spans: Vec<String> = (0..batch_size)
        .map(|i| {
            // Unique so nothing collapses on the record key.
            let n = ((agent as u128) << 96 | (seq as u128) << 32 | i as u128) + 1;
            format!(
                r#"{{"traceId":"{n:032x}","spanId":"{:016x}","name":"llm-call",
                "startTimeUnixNano":"1770757802596000000",
                "endTimeUnixNano":"1770757803796000000",
                "attributes":[
                  {{"key":"gen_ai.request.model","value":{{"stringValue":"gpt-4o"}}}},
                  {{"key":"gen_ai.usage.input_tokens","value":{{"intValue":"{}"}}}},
                  {{"key":"trace.observation.type","value":{{"stringValue":"generation"}}}},
                  {{"key":"trace.observation.input","value":{{"stringValue":"{}"}}}},
                  {{"key":"trace.observation.output","value":{{"stringValue":"{}"}}}},
                  {{"key":"trace.session.id","value":{{"stringValue":"session-{}"}}}},
                  {{"key":"user.id","value":{{"stringValue":"user-{}"}}}}
                ]}}"#,
                (n as u64).max(1),
                12 + i % 500,
                if field_bytes == 0 {
                    "what is spurdb? ".repeat(8)
                } else {
                    filler(field_bytes, i)
                },
                if field_bytes == 0 {
                    "spurdb is an llm trace store. ".repeat(8)
                } else {
                    filler(field_bytes, i + 5000)
                },
                i % 100,
                agent,
            )
        })
        .collect();
    format!(
        r#"{{"resourceSpans":[{{
          "resource":{{"attributes":[
            {{"key":"service.name","value":{{"stringValue":"agent-{agent}"}}}},
            {{"key":"telemetry.sdk.language","value":{{"stringValue":"python"}}}}]}},
          "scopeSpans":[{{"scope":{{"name":"test-sdk","version":"1.0"}},
            "spans":[{}]}}]}}]}}"#,
        spans.join(",")
    )
}

/// Exports from a captured OTLP file, one `resourceSpans` array per line.
pub fn load_corpus(path: &str, max_exports: usize) -> std::io::Result<Vec<String>> {
    use std::io::BufRead;

    fn buf_to_hex(v: &sonic_rs::Value) -> Option<String> {
        use sonic_rs::{JsonContainerTrait, JsonValueTrait};
        let data = v.get("data")?.as_array()?;
        Some(
            data.iter()
                .filter_map(|b| b.as_u64())
                .map(|b| format!("{b:02x}"))
                .collect(),
        )
    }

    fn fix_span(sp: &mut sonic_rs::Value) {
        use sonic_rs::JsonValueTrait;
        for k in ["traceId", "spanId", "parentSpanId"] {
            if let Some(hex) = sp.get(k).and_then(buf_to_hex) {
                sp[k] = sonic_rs::Value::from(hex.as_str());
            }
        }
        for k in ["startTimeUnixNano", "endTimeUnixNano"] {
            if let Some(n) = sp.get(k).and_then(|v| v.as_u64()) {
                sp[k] = sonic_rs::Value::from(n.to_string().as_str());
            }
        }
    }

    use sonic_rs::JsonValueMutTrait;
    let f = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut out = Vec::with_capacity(max_exports.min(1024));
    for line in f.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let Ok(mut rss) = sonic_rs::from_str::<sonic_rs::Value>(&line) else {
            continue;
        };
        if let Some(arr) = rss.as_array_mut() {
            for rs in arr.iter_mut() {
                if let Some(sss) = rs.get_mut("scopeSpans").and_then(|v| v.as_array_mut()) {
                    for ss in sss.iter_mut() {
                        if let Some(sps) = ss.get_mut("spans").and_then(|v| v.as_array_mut()) {
                            for sp in sps.iter_mut() {
                                fix_span(sp);
                            }
                        }
                    }
                }
            }
        }
        let Ok(body) = sonic_rs::to_string(&rss) else {
            continue;
        };
        out.push(format!(r#"{{"resourceSpans":{body}}}"#));
        if out.len() >= max_exports {
            break;
        }
    }
    Ok(out)
}

pub fn corpus_to_protobuf(body: &str) -> Option<Vec<u8>> {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{
        any_value, AnyValue as PbAny, ArrayValue, InstrumentationScope, KeyValue, KeyValueList,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{
        span::SpanKind, status::StatusCode, ResourceSpans, ScopeSpans, Span as PbSpan, Status,
    };
    use prost::Message;

    fn hex_to_bytes(s: &str) -> Vec<u8> {
        (0..s.len() / 2)
            .filter_map(|i| u8::from_str_radix(s.get(i * 2..i * 2 + 2)?, 16).ok())
            .collect()
    }

    fn any(v: &crate::writer::otlp::AnyValue) -> PbAny {
        use crate::writer::otlp::AnyValue as A;
        PbAny {
            value: Some(match v {
                A::Str(s) => any_value::Value::StringValue(s.clone()),
                A::Bool(b) => any_value::Value::BoolValue(*b),
                A::Int(i) => any_value::Value::IntValue(*i),
                A::Double(d) => any_value::Value::DoubleValue(*d),
                A::Bytes(b) => any_value::Value::BytesValue(b.clone()),
                A::Array(items) => any_value::Value::ArrayValue(ArrayValue {
                    values: items.iter().map(any).collect(),
                }),
                A::KvList(kvs) => any_value::Value::KvlistValue(KeyValueList {
                    values: kvs
                        .iter()
                        .map(|(k, v)| KeyValue {
                            key: k.clone(),
                            value: Some(any(v)),
                            ..Default::default()
                        })
                        .collect(),
                }),
            }),
        }
    }

    fn kvs(attrs: &crate::writer::otlp::Attrs) -> Vec<KeyValue> {
        // Sorted: a fixture must not differ between runs.
        let mut keys: Vec<&String> = attrs.keys().collect();
        keys.sort();
        keys.into_iter()
            .map(|k| KeyValue {
                key: k.clone(),
                value: Some(any(&attrs[k])),
                ..Default::default()
            })
            .collect()
    }

    let spans = crate::writer::decoder::decode_json(body.as_bytes()).ok()?;
    if spans.is_empty() {
        return None;
    }

    type Key = (usize, Option<String>, Option<String>);
    let mut groups: Vec<(Key, std::sync::Arc<_>, Vec<PbSpan>)> = Vec::new();
    for sp in &spans {
        let pb = PbSpan {
            trace_id: hex_to_bytes(&sp.trace_id),
            span_id: hex_to_bytes(&sp.span_id),
            parent_span_id: hex_to_bytes(&sp.parent_span_id),
            name: sp.name.clone(),
            kind: SpanKind::Unspecified as i32,
            start_time_unix_nano: sp.start_time_unix_nano,
            end_time_unix_nano: sp.end_time_unix_nano,
            attributes: kvs(&sp.attributes),
            status: sp.status_code.map(|c| Status {
                code: if c == StatusCode::Error as i32 {
                    StatusCode::Error as i32
                } else {
                    c
                },
                message: sp.status_message.clone().unwrap_or_default(),
            }),
            ..Default::default()
        };
        let key: Key = (
            std::sync::Arc::as_ptr(&sp.resource_attributes) as usize,
            sp.scope_name.clone(),
            sp.scope_version.clone(),
        );
        match groups.iter_mut().find(|(k, _, _)| *k == key) {
            Some((_, _, v)) => v.push(pb),
            None => groups.push((
                key,
                std::sync::Arc::clone(&sp.resource_attributes),
                vec![pb],
            )),
        }
    }

    let mut by_resource: Vec<(usize, Vec<ScopeSpans>, std::sync::Arc<_>)> = Vec::new();
    for ((res_ptr, name, version), res, spans) in groups {
        let ss = ScopeSpans {
            scope: match (&name, &version) {
                (None, None) => None,
                _ => Some(InstrumentationScope {
                    name: name.clone().unwrap_or_default(),
                    version: version.clone().unwrap_or_default(),
                    ..Default::default()
                }),
            },
            spans,
            ..Default::default()
        };
        match by_resource.iter_mut().find(|(p, _, _)| *p == res_ptr) {
            Some((_, v, _)) => v.push(ss),
            None => by_resource.push((res_ptr, vec![ss], res)),
        }
    }

    let req = ExportTraceServiceRequest {
        resource_spans: by_resource
            .into_iter()
            .map(|(_, scope_spans, res)| ResourceSpans {
                resource: Some(Resource {
                    attributes: kvs(&res),
                    ..Default::default()
                }),
                scope_spans,
                ..Default::default()
            })
            .collect(),
    };
    Some(req.encode_to_vec())
}

#[cfg(test)]
mod protobuf_corpus_tests {
    use super::*;

    #[test]
    fn round_trip_preserves_every_span() {
        let json = r#"{"resourceSpans":[{"resource":{"attributes":[
            {"key":"service.name","value":{"stringValue":"svc-a"}}]},
          "scopeSpans":[{"scope":{"name":"sc","version":"1.2"},"spans":[
            {"traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"b7ad6b7169203331",
             "parentSpanId":"b7ad6b7169203330","name":"one",
             "startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000001000000000",
             "status":{"code":2,"message":"boom"},
             "attributes":[
               {"key":"s","value":{"stringValue":"text"}},
               {"key":"i","value":{"intValue":"42"}},
               {"key":"b","value":{"boolValue":true}},
               {"key":"d","value":{"doubleValue":1.5}},
               {"key":"arr","value":{"arrayValue":{"values":[{"stringValue":"x"}]}}}]},
            {"traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"b7ad6b7169203332",
             "name":"two",
             "startTimeUnixNano":"1700000002000000000","endTimeUnixNano":"1700000003000000000",
             "attributes":[]}]}]}]}"#;

        let from_json = crate::writer::decoder::decode_json(json.as_bytes()).expect("json decodes");
        let pb = corpus_to_protobuf(json).expect("converts");
        let from_pb = crate::writer::decoder::decode_protobuf(&pb).expect("protobuf decodes");

        assert_eq!(from_json.len(), from_pb.len(), "span count changed");
        for (j, p) in from_json.iter().zip(from_pb.iter()) {
            assert_eq!(j.trace_id, p.trace_id);
            assert_eq!(j.span_id, p.span_id);
            assert_eq!(j.parent_span_id, p.parent_span_id);
            assert_eq!(j.name, p.name);
            assert_eq!(j.start_time_unix_nano, p.start_time_unix_nano);
            assert_eq!(j.end_time_unix_nano, p.end_time_unix_nano);
            assert_eq!(j.status_code, p.status_code);
            assert_eq!(j.status_message, p.status_message);
            assert_eq!(j.scope_name, p.scope_name);
            assert_eq!(j.scope_version, p.scope_version);
            assert_eq!(
                j.attributes, p.attributes,
                "attributes differ for {}",
                j.name
            );
            assert_eq!(
                *j.resource_attributes, *p.resource_attributes,
                "resource attributes differ for {}",
                j.name
            );
        }
    }

    #[test]
    fn an_export_with_no_spans_converts_to_nothing() {
        assert!(corpus_to_protobuf(r#"{"resourceSpans":[]}"#).is_none());
    }
}
