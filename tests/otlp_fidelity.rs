// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Span payloads, residual attributes, resource/scope attributes and events agree over JSON and protobuf.

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as V, AnyValue as PbAny, ArrayValue, InstrumentationScope, KeyValue,
    KeyValueList,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{
    span, status, ResourceSpans, ScopeSpans, Span, Status,
};
use prost::Message;
use serde_json::{json, Value as J};
use spurdb::writer::convert::convert;
use spurdb::writer::decoder::{decode, Encoding};
use spurdb::writer::otlp::{AnyValue, Attrs, Span as OtlpSpan, SpanEvent};
use spurdb::writer::sink::{Columns, Value};
use std::collections::BTreeMap;

const TRACE: &str = "5b8efff798038103d269b633813fc60c";
const SPAN: &str = "eee19b7ec3c1b174";
const PARENT: &str = "eee19b7ec3c1b173";
const START: u64 = 1_764_000_000_123_456_789;
const EVENT_TIME: u64 = 1_764_000_008_123_456_789;
const STACK: &str = "Traceback (most recent call last):\n  File \"tools.py\", line 88, in issue_refund\nTimeoutError: payment service timeout";

fn kv(key: &str, v: V) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(PbAny { value: Some(v) }),
        ..Default::default()
    }
}

fn unhex(id: &str) -> Vec<u8> {
    (0..id.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&id[i..i + 2], 16).unwrap())
        .collect()
}

fn s(v: &str) -> V {
    V::StringValue(v.into())
}

/// The same export as `json_export`, built with the protobuf types.
fn protobuf_export() -> Vec<u8> {
    let span = Span {
        trace_id: unhex(TRACE),
        span_id: unhex(SPAN),
        parent_span_id: unhex(PARENT),
        name: "execute_tool issue_refund".into(),
        kind: span::SpanKind::Internal as i32,
        start_time_unix_nano: START,
        end_time_unix_nano: START + 8_000_000_000,
        attributes: vec![
            kv("gen_ai.operation.name", s("execute_tool")),
            kv("gen_ai.tool.name", s("issue_refund")),
            kv("gen_ai.tool.call.id", s("call_b44bc971")),
            kv("gen_ai.tool.call.arguments", s(r#"{"order_id":981}"#)),
            kv("gen_ai.provider.name", s("openai")),
            kv("gen_ai.conversation.id", s("conv-bob-1")),
            kv("user.id", s("bob")),
            kv("error.type", s("TimeoutError")),
            kv("http.response.status_code", V::IntValue(504)),
            kv("gen_ai.request.temperature", V::DoubleValue(0.25)),
            kv("retry.enabled", V::BoolValue(true)),
            kv(
                "gen_ai.response.finish_reasons",
                V::ArrayValue(ArrayValue {
                    values: vec![PbAny {
                        value: Some(s("stop")),
                    }],
                }),
            ),
            kv(
                "acme.request",
                V::KvlistValue(KeyValueList {
                    values: vec![kv("attempt", V::IntValue(2))],
                }),
            ),
            kv("acme.digest", V::BytesValue(vec![0xde, 0xad, 0xbe, 0xef])),
        ],
        events: vec![
            span::Event {
                time_unix_nano: START + 1_000,
                name: "retry".into(),
                attributes: vec![
                    kv("attempt", V::IntValue(1)),
                    kv("backoff.ms", V::DoubleValue(1.5)),
                ],
                dropped_attributes_count: 0,
            },
            span::Event {
                time_unix_nano: EVENT_TIME,
                name: "exception".into(),
                attributes: vec![
                    kv("exception.type", s("TimeoutError")),
                    kv("exception.message", s("payment service timeout")),
                    kv("exception.stacktrace", s(STACK)),
                    kv("exception.escaped", V::BoolValue(false)),
                ],
                dropped_attributes_count: 3,
            },
        ],
        status: Some(Status {
            message: "payment service timeout".into(),
            code: status::StatusCode::Error as i32,
        }),
        ..Default::default()
    };
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![
                    kv("service.name", s("acme-support-agent")),
                    kv("host.name", s("agent-7f9c")),
                    kv("cloud.region", s("us-west-2")),
                ],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "acme.agent".into(),
                    version: "0.9.3".into(),
                    attributes: vec![
                        kv("acme.team", s("support")),
                        kv("acme.shard", V::IntValue(7)),
                    ],
                    dropped_attributes_count: 0,
                }),
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// OTLP/JSON per the spec: hex IDs, 64-bit integers as strings, bytes as base64.
fn json_export() -> Vec<u8> {
    let a = |k: &str, v: J| json!({"key": k, "value": v});
    json!({"resourceSpans": [{
        "resource": {"attributes": [
            a("service.name", json!({"stringValue": "acme-support-agent"})),
            a("host.name", json!({"stringValue": "agent-7f9c"})),
            a("cloud.region", json!({"stringValue": "us-west-2"})),
        ]},
        "scopeSpans": [{
            "scope": {"name": "acme.agent", "version": "0.9.3", "attributes": [
                a("acme.team", json!({"stringValue": "support"})),
                a("acme.shard", json!({"intValue": "7"})),
            ]},
            "spans": [{
                "traceId": TRACE, "spanId": SPAN, "parentSpanId": PARENT,
                "name": "execute_tool issue_refund", "kind": 1,
                "startTimeUnixNano": START.to_string(),
                "endTimeUnixNano": (START + 8_000_000_000).to_string(),
                "attributes": [
                    a("gen_ai.operation.name", json!({"stringValue": "execute_tool"})),
                    a("gen_ai.tool.name", json!({"stringValue": "issue_refund"})),
                    a("gen_ai.tool.call.id", json!({"stringValue": "call_b44bc971"})),
                    a("gen_ai.tool.call.arguments", json!({"stringValue": r#"{"order_id":981}"#})),
                    a("gen_ai.provider.name", json!({"stringValue": "openai"})),
                    a("gen_ai.conversation.id", json!({"stringValue": "conv-bob-1"})),
                    a("user.id", json!({"stringValue": "bob"})),
                    a("error.type", json!({"stringValue": "TimeoutError"})),
                    a("http.response.status_code", json!({"intValue": "504"})),
                    a("gen_ai.request.temperature", json!({"doubleValue": 0.25})),
                    a("retry.enabled", json!({"boolValue": true})),
                    a("gen_ai.response.finish_reasons", json!({"arrayValue": {"values": [{"stringValue": "stop"}]}})),
                    a("acme.request", json!({"kvlistValue": {"values": [a("attempt", json!({"intValue": "2"}))]}})),
                    a("acme.digest", json!({"bytesValue": "3q2+7w=="})),
                ],
                "events": [
                    {"timeUnixNano": (START + 1_000).to_string(), "name": "retry", "attributes": [
                        a("attempt", json!({"intValue": "1"})),
                        a("backoff.ms", json!({"doubleValue": 1.5})),
                    ]},
                    {"timeUnixNano": EVENT_TIME.to_string(), "name": "exception", "droppedAttributesCount": 3, "attributes": [
                        a("exception.type", json!({"stringValue": "TimeoutError"})),
                        a("exception.message", json!({"stringValue": "payment service timeout"})),
                        a("exception.stacktrace", json!({"stringValue": STACK})),
                        a("exception.escaped", json!({"boolValue": false})),
                    ]},
                ],
                "status": {"code": 2, "message": "payment service timeout"},
            }],
        }],
    }]})
    .to_string()
    .into_bytes()
}

fn row(body: &[u8], encoding: Encoding) -> Columns {
    let spans = decode(body, encoding).expect("standard OTLP decodes");
    assert_eq!(spans.len(), 1);
    convert(&spans[0], 1_764_000_100_000_000).record.columns
}

fn str_map(c: &Columns, col: &str) -> BTreeMap<String, String> {
    match c.get(col) {
        Some(Value::StrMap(m)) => m.clone(),
        other => panic!("{col}: expected a map, got {other:?}"),
    }
}

fn text(c: &Columns, col: &str) -> String {
    match c.get(col) {
        Some(Value::Str(v)) => v.clone(),
        other => panic!("{col}: expected text, got {other:?}"),
    }
}

fn events(c: &Columns) -> Vec<J> {
    match serde_json::from_str(&text(c, "events")).unwrap() {
        J::Array(items) => items,
        other => panic!("events is not an array: {other}"),
    }
}

#[test]
fn json_and_protobuf_store_identical_rows() {
    let pb = row(&protobuf_export(), Encoding::Protobuf);
    let js = row(&json_export(), Encoding::Json);
    for col in spurdb::common::schema::ALL_COLUMNS.iter() {
        assert_eq!(
            pb.get(col),
            js.get(col),
            "{col} differs between protobuf and JSON"
        );
    }
}

#[test]
fn non_payload_span_attributes_keep_their_encoding() {
    for c in [
        row(&protobuf_export(), Encoding::Protobuf),
        row(&json_export(), Encoding::Json),
    ] {
        let attrs = str_map(&c, "attributes");
        assert_eq!(attrs.len(), 10, "{attrs:?}");
        let expect = [
            ("gen_ai.tool.call.id", "call_b44bc971"),
            ("error.type", "TimeoutError"),
            ("http.response.status_code", "504"),
            ("gen_ai.request.temperature", "0.25"),
            ("retry.enabled", "true"),
            ("gen_ai.response.finish_reasons", r#"["stop"]"#),
            ("acme.request", r#"{"attempt":2}"#),
            ("acme.digest", "deadbeef"),
        ];
        for (k, v) in expect {
            assert_eq!(attrs.get(k).map(String::as_str), Some(v), "{k}");
        }
    }
}

#[test]
fn resource_and_scope_attributes_are_stored() {
    let c = row(&json_export(), Encoding::Json);
    assert_eq!(
        str_map(&c, "resource_attributes"),
        BTreeMap::from([
            ("cloud.region".to_string(), "us-west-2".to_string()),
            ("host.name".to_string(), "agent-7f9c".to_string()),
            ("service.name".to_string(), "acme-support-agent".to_string()),
        ])
    );
    assert_eq!(
        str_map(&c, "scope_attributes"),
        BTreeMap::from([
            ("acme.shard".to_string(), "7".to_string()),
            ("acme.team".to_string(), "support".to_string()),
        ])
    );
}

#[test]
fn events_keep_wire_order_exact_time_types_and_exception_details() {
    let c = row(&protobuf_export(), Encoding::Protobuf);
    let ev = events(&c);
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[0]["name"], "retry");
    assert_eq!(ev[0]["time"], "2025-11-24T16:00:00.123457789Z");
    assert_eq!(
        ev[0]["attributes"],
        json!({"attempt": 1, "backoff.ms": 1.5})
    );
    assert!(
        ev[0].get("dropped_attributes_count").is_none(),
        "omitted when zero"
    );

    assert_eq!(ev[1]["name"], "exception");
    assert_eq!(
        ev[1]["time"], "2025-11-24T16:00:08.123456789Z",
        "nanoseconds survive"
    );
    assert_eq!(ev[1]["attributes"]["exception.type"], "TimeoutError");
    assert_eq!(
        ev[1]["attributes"]["exception.stacktrace"], STACK,
        "multi-line text verbatim"
    );
    assert_eq!(
        ev[1]["attributes"]["exception.escaped"], false,
        "booleans stay booleans"
    );
    assert_eq!(ev[1]["dropped_attributes_count"], 3);
}

#[test]
fn standard_conversation_and_provider_attributes_fill_their_columns() {
    let c = row(&json_export(), Encoding::Json);
    assert_eq!(text(&c, "session_id"), "conv-bob-1");
    assert_eq!(text(&c, "provider_name"), "openai");
    assert_eq!(text(&c, "type"), "TOOL");
    assert_eq!(text(&c, "observation_level"), "ERROR");
    assert_eq!(text(&c, "status_message"), "payment service timeout");
    assert_eq!(text(&c, "input"), r#"{"order_id":981}"#);
}

fn span_with(attrs: &[(&str, &str)]) -> OtlpSpan {
    OtlpSpan {
        trace_id: TRACE.into(),
        span_id: SPAN.into(),
        start_time_unix_nano: START,
        attributes: attrs
            .iter()
            .map(|(k, v)| (k.to_string(), AnyValue::Str(v.to_string())))
            .collect(),
        ..Default::default()
    }
}

fn converted(span: &OtlpSpan) -> Columns {
    convert(span, 1).record.columns
}

#[test]
fn session_id_prefers_session_id_then_trace_session_then_conversation() {
    let all = [
        ("session.id", "a"),
        ("trace.session.id", "b"),
        ("gen_ai.conversation.id", "c"),
    ];
    assert_eq!(text(&converted(&span_with(&all)), "session_id"), "a");
    assert_eq!(text(&converted(&span_with(&all[1..])), "session_id"), "b");
    assert_eq!(text(&converted(&span_with(&all[2..])), "session_id"), "c");
}

#[test]
fn provider_name_prefers_the_current_semantic_convention() {
    let all = [
        ("gen_ai.provider.name", "a"),
        ("gen_ai.system", "b"),
        ("ai.model.provider", "c"),
    ];
    assert_eq!(text(&converted(&span_with(&all)), "provider_name"), "a");
    assert_eq!(
        text(&converted(&span_with(&all[1..])), "provider_name"),
        "b"
    );
    assert_eq!(
        text(&converted(&span_with(&all[2..])), "provider_name"),
        "c"
    );
}

#[test]
fn a_bare_span_leaves_the_new_columns_null() {
    let c = converted(&span_with(&[]));
    for col in [
        "attributes",
        "resource_attributes",
        "scope_attributes",
        "events",
        "provider_name",
    ] {
        assert!(
            c.get(col).is_none(),
            "{col} should be null, got {:?}",
            c.get(col)
        );
    }
}

/// Conversion must be byte-identical for identical spans (replay idempotency),
/// whatever order the attribute maps happen to iterate in.
#[test]
fn conversion_is_deterministic_across_map_orders() {
    let keys: Vec<String> = (0..40).map(|i| format!("k{i:02}")).collect();
    let build = |order: &[String]| {
        let mut attributes = Attrs::default();
        for k in order {
            attributes.insert(k.clone(), AnyValue::Int(k[1..].parse().unwrap()));
        }
        OtlpSpan {
            trace_id: TRACE.into(),
            span_id: SPAN.into(),
            start_time_unix_nano: START,
            attributes: attributes.clone(),
            resource_attributes: std::sync::Arc::new(attributes.clone()),
            scope_attributes: std::sync::Arc::new(attributes.clone()),
            events: vec![SpanEvent {
                time_unix_nano: EVENT_TIME,
                name: "e".into(),
                attributes,
                dropped_attributes_count: 0,
            }],
            ..Default::default()
        }
    };
    let forward = converted(&build(&keys));
    let mut reversed = keys.clone();
    reversed.reverse();
    let backward = converted(&build(&reversed));
    for col in [
        "attributes",
        "resource_attributes",
        "scope_attributes",
        "events",
    ] {
        assert_eq!(forward.get(col), backward.get(col), "{col}");
    }
    let ev = text(&forward, "events");
    let first = ev.find("\"k00\"").unwrap();
    let last = ev.find("\"k39\"").unwrap();
    assert!(first < last, "event attribute keys are sorted: {ev}");
}

#[test]
fn events_with_no_name_attributes_or_time_still_round_trip() {
    let span = OtlpSpan {
        trace_id: TRACE.into(),
        span_id: SPAN.into(),
        events: vec![SpanEvent::default()],
        ..Default::default()
    };
    let ev = events(&converted(&span));
    assert_eq!(
        ev,
        vec![json!({"time": "1970-01-01T00:00:00.000000000Z", "name": "", "attributes": {}})]
    );
}

/// One request with two resources, each with two scopes: every span keeps its own.
fn multi_scope_exports() -> (Vec<u8>, Vec<u8>) {
    let ids = [
        ("r1", "s1", "1111111111111111"),
        ("r1", "s2", "2222222222222222"),
        ("r2", "s1", "3333333333333333"),
        ("r2", "s2", "4444444444444444"),
    ];
    let mut pb = ExportTraceServiceRequest::default();
    let mut js = Vec::new();
    for r in ["r1", "r2"] {
        let mut scopes = Vec::new();
        let mut js_scopes = Vec::new();
        for sc in ["s1", "s2"] {
            let span_id = ids.iter().find(|(a, b, _)| *a == r && *b == sc).unwrap().2;
            scopes.push(ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: format!("scope-{sc}"),
                    attributes: vec![kv("scope.tag", s(&format!("{r}-{sc}")))],
                    ..Default::default()
                }),
                spans: vec![Span {
                    trace_id: unhex(TRACE),
                    span_id: unhex(span_id),
                    name: format!("{r}/{sc}"),
                    start_time_unix_nano: START,
                    ..Default::default()
                }],
                ..Default::default()
            });
            js_scopes.push(json!({
                "scope": {"name": format!("scope-{sc}"), "attributes": [
                    {"key": "scope.tag", "value": {"stringValue": format!("{r}-{sc}")}}]},
                "spans": [{"traceId": TRACE, "spanId": span_id, "name": format!("{r}/{sc}"),
                           "startTimeUnixNano": START.to_string()}],
            }));
        }
        pb.resource_spans.push(ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv("host.name", s(&format!("host-{r}")))],
                ..Default::default()
            }),
            scope_spans: scopes,
            ..Default::default()
        });
        js.push(json!({
            "resource": {"attributes": [{"key": "host.name", "value": {"stringValue": format!("host-{r}")}}]},
            "scopeSpans": js_scopes,
        }));
    }
    (
        pb.encode_to_vec(),
        json!({ "resourceSpans": js }).to_string().into_bytes(),
    )
}

#[test]
fn several_resources_and_scopes_keep_their_own_attributes_in_both_encodings() {
    let (pb, js) = multi_scope_exports();
    for (body, encoding) in [(pb, Encoding::Protobuf), (js, Encoding::Json)] {
        let spans = decode(&body, encoding).unwrap();
        assert_eq!(spans.len(), 4, "{encoding:?}");
        for span in &spans {
            let c = convert(span, 1).record.columns;
            let (r, sc) = span.name.split_once('/').unwrap();
            assert_eq!(
                str_map(&c, "resource_attributes"),
                BTreeMap::from([("host.name".to_string(), format!("host-{r}"))]),
                "{encoding:?} {}",
                span.name
            );
            assert_eq!(
                str_map(&c, "scope_attributes"),
                BTreeMap::from([("scope.tag".to_string(), format!("{r}-{sc}"))]),
                "{encoding:?} {}",
                span.name
            );
            assert_eq!(text(&c, "scope_name"), format!("scope-{sc}"));
        }
    }
}

/// Values at the edges of the wire formats decode to the same row in both encodings.
#[test]
fn edge_values_decode_identically_in_both_encodings() {
    let span = Span {
        trace_id: unhex(TRACE),
        span_id: unhex(SPAN),
        name: "édge ✓".into(),
        start_time_unix_nano: u64::MAX / 2,
        attributes: vec![
            kv("empty", s("")),
            kv("emoji", s("refund 💸 \"quoted\" \\ back\nslash")),
            kv("max", V::IntValue(i64::MAX)),
            kv("min", V::IntValue(i64::MIN)),
            kv("zero.double", V::DoubleValue(0.0)),
            kv("empty.array", V::ArrayValue(ArrayValue { values: vec![] })),
        ],
        events: vec![span::Event {
            time_unix_nano: 0,
            name: String::new(),
            ..Default::default()
        }],
        status: Some(Status {
            message: String::new(),
            code: status::StatusCode::Unset as i32,
        }),
        ..Default::default()
    };
    let pb = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec();
    let a = |k: &str, v: J| json!({"key": k, "value": v});
    let js = json!({"resourceSpans": [{"scopeSpans": [{"spans": [{
        "traceId": TRACE, "spanId": SPAN, "name": "édge ✓",
        "startTimeUnixNano": (u64::MAX / 2).to_string(),
        "attributes": [
            a("empty", json!({"stringValue": ""})),
            a("emoji", json!({"stringValue": "refund 💸 \"quoted\" \\ back\nslash"})),
            a("max", json!({"intValue": i64::MAX.to_string()})),
            a("min", json!({"intValue": i64::MIN.to_string()})),
            a("zero.double", json!({"doubleValue": 0.0})),
            a("empty.array", json!({"arrayValue": {}})),
        ],
        "events": [{"timeUnixNano": "0", "name": ""}],
        "status": {"code": 0},
    }]}]}]})
    .to_string()
    .into_bytes();
    let pb = row(&pb, Encoding::Protobuf);
    let js = row(&js, Encoding::Json);
    for col in spurdb::common::schema::ALL_COLUMNS.iter() {
        assert_eq!(
            pb.get(col),
            js.get(col),
            "{col} differs between protobuf and JSON"
        );
    }
    let attrs = str_map(&pb, "attributes");
    assert_eq!(attrs["max"], i64::MAX.to_string());
    assert_eq!(attrs["min"], i64::MIN.to_string());
    assert_eq!(attrs["emoji"], "refund 💸 \"quoted\" \\ back\nslash");
    assert_eq!(attrs["empty.array"], "[]");
    assert_eq!(
        text(&pb, "observation_level"),
        "DEFAULT",
        "UNSET status is not an error"
    );
}

mod http {
    //! Through the real endpoint and workers into Parquet: JSON, protobuf, and both gzipped.

    use super::{json_export, protobuf_export};
    use axum::body::Body;
    use axum::http::{header, Request, StatusCode};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use spurdb::writer::endpoint::{router, AppState};
    use spurdb::writer::workers::{WorkerConfig, Workers};
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tower::ServiceExt;

    fn app(dir: &Path) -> axum::Router {
        let writer = Workers::from_url(
            dir.to_str().unwrap(),
            None,
            WorkerConfig {
                schema_version: spurdb::common::schema::SchemaVersion::V1,
                max_delay: std::time::Duration::from_millis(20),
                threads: 1,
                ..WorkerConfig::default()
            },
        )
        .unwrap();
        router(AppState {
            writer,
            max_body_bytes: Some(1024 * 1024),
            metrics: None,
            rate_limiter: Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
                spurdb::writer::rate_limiter::RateLimitConfig::default(),
            )),
            admission: None,
        })
    }

    fn gzip(data: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(data).unwrap();
        gz.finish().unwrap()
    }

    /// Every stored column of the single row, as display text.
    fn stored_row(dir: &Path) -> BTreeMap<String, String> {
        let mut files = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).unwrap().flatten() {
                if e.path().is_dir() {
                    stack.push(e.path());
                } else if e.path().extension().is_some_and(|x| x == "parquet") {
                    files.push(e.path());
                }
            }
        }
        assert_eq!(files.len(), 1, "{dir:?}: {files:?}");
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&files[0]).unwrap())
                .unwrap()
                .build()
                .unwrap();
        let mut row = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            assert_eq!(batch.num_rows(), 1);
            for (field, col) in batch.schema().fields().iter().zip(batch.columns()) {
                let f = arrow::util::display::ArrayFormatter::try_new(
                    col.as_ref(),
                    &arrow::util::display::FormatOptions::default().with_null("NULL"),
                )
                .unwrap();
                row.insert(field.name().clone(), f.value(0).to_string());
            }
        }
        row
    }

    #[tokio::test]
    async fn json_protobuf_and_gzip_store_identical_rows() {
        let cases = [
            ("json", "application/json", false, json_export()),
            ("json-gzip", "application/json", true, json_export()),
            (
                "protobuf",
                "application/x-protobuf",
                false,
                protobuf_export(),
            ),
            (
                "protobuf-gzip",
                "application/x-protobuf",
                true,
                protobuf_export(),
            ),
        ];
        let mut rows = Vec::new();
        for (tag, content_type, gzipped, body) in cases {
            let dir: PathBuf = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
                .join(format!("otlp-http-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let mut req = Request::post("/v1/traces")
                .header(header::AUTHORIZATION, "Basic cGs6c2s=")
                .header(header::CONTENT_TYPE, content_type);
            if gzipped {
                req = req.header(header::CONTENT_ENCODING, "gzip");
            }
            let body = if gzipped { gzip(&body) } else { body };
            let response = app(&dir)
                .oneshot(req.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{tag}");
            let mut row = stored_row(&dir);
            // Arrival time and body size legitimately differ between requests.
            row.remove("written_at");
            row.remove("event_bytes");
            rows.push((tag, row));
            let _ = std::fs::remove_dir_all(&dir);
        }
        let (_, first) = &rows[0];
        assert_eq!(first.len(), 41, "every stored column but the two excluded");
        for col in [
            "attributes",
            "resource_attributes",
            "scope_attributes",
            "events",
            "provider_name",
        ] {
            assert_ne!(first[col], "NULL", "{col} must be stored over HTTP");
        }
        assert!(
            first["events"].contains("exception.stacktrace"),
            "{}",
            first["events"]
        );
        for (tag, row) in &rows[1..] {
            for (col, value) in first {
                assert_eq!(&row[col], value, "{tag}: {col} differs from json");
            }
        }
    }
}

#[test]
fn residual_attributes_exclude_payload_aliases_and_keep_custom_keys() {
    let span = OtlpSpan {
        attributes: Attrs::from_iter([
            (
                "trace.observation.input".into(),
                AnyValue::Str("selected".into()),
            ),
            (
                "gen_ai.input.messages".into(),
                AnyValue::Str("fallback".into()),
            ),
            ("custom.payload".into(), AnyValue::Str("selected".into())),
            (
                "gen_ai.tool.call.id".into(),
                AnyValue::Str("call-42".into()),
            ),
        ]),
        ..OtlpSpan::default()
    };
    let c = convert(&span, 1).record.columns;
    assert_eq!(text(&c, "input"), "selected");
    let attrs = str_map(&c, "attributes");
    assert!(!attrs.contains_key("trace.observation.input"));
    assert!(!attrs.contains_key("gen_ai.input.messages"));
    assert_eq!(attrs["custom.payload"], "selected");
    assert_eq!(attrs["gen_ai.tool.call.id"], "call-42");
}

#[test]
fn only_payload_and_metadata_leave_null_span_attributes() {
    let span = OtlpSpan {
        attributes: Attrs::from_iter([
            (
                "gen_ai.input.messages".into(),
                AnyValue::Str("hello".into()),
            ),
            (
                "trace.observation.metadata.team".into(),
                AnyValue::Str("support".into()),
            ),
        ]),
        ..OtlpSpan::default()
    };
    let c = convert(&span, 1).record.columns;
    assert_eq!(text(&c, "input"), "hello");
    assert_eq!(str_map(&c, "metadata")["team"], "support");
    assert!(c.get("attributes").is_none());
}

#[test]
fn explicit_payload_precedence_is_independent_per_column() {
    for (primary, value, expected_input, expected_output) in [
        ("trace.observation.input", "", "", "sdk output"),
        (
            "trace.observation.output",
            "explicit",
            "sdk input",
            "explicit",
        ),
    ] {
        let span = OtlpSpan {
            attributes: Attrs::from_iter([
                (primary.into(), AnyValue::Str(value.into())),
                (
                    "gen_ai.input.messages".into(),
                    AnyValue::Str("sdk input".into()),
                ),
                (
                    "gen_ai.output.messages".into(),
                    AnyValue::Str("sdk output".into()),
                ),
            ]),
            ..OtlpSpan::default()
        };
        let c = convert(&span, 1).record.columns;
        assert_eq!(text(&c, "input"), expected_input);
        assert_eq!(text(&c, "output"), expected_output);
        assert!(c.get("attributes").is_none());
    }
}
