// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! OTLP/JSON decoding against a worked example payload, then through `convert`.

use spurdb::writer::convert::convert;
use spurdb::writer::decoder::{decode, decode_json, DecodeError, Encoding};
use spurdb::writer::otlp::AnyValue;

const DOC_EXPORT: &str = r#"{"resourceSpans": [{
  "resource": {"attributes": [
    {"key": "service.name", "value": {"stringValue": "travel-agent"}},
    {"key": "telemetry.sdk.language", "value": {"stringValue": "python"}}]},
  "scopeSpans": [{
    "scope": {"name": "test-sdk", "version": "1.0"},
    "spans": [{
      "traceId": "9f36cbb09e1e0d3dc63e363a6c9a5f1e",
      "spanId": "b7ad6b7169203331",
      "parentSpanId": "",
      "name": "llm-call",
      "startTimeUnixNano": "1770757802596000000",
      "endTimeUnixNano": "1770757803796000000",
      "attributes": [
        {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-4o"}},
        {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "12"}},
        {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "9"}},
        {"key": "trace.observation.type", "value": {"stringValue": "generation"}},
        {"key": "trace.observation.input", "value": {"stringValue": "[{\"role\":\"user\",\"content\":\"What is spurdb?\"}]"}},
        {"key": "trace.observation.output", "value": {"stringValue": "{\"role\":\"assistant\",\"content\":\"…\"}"}},
        {"key": "trace.observation.metadata.region", "value": {"stringValue": "us-west"}},
        {"key": "trace.session.id", "value": {"stringValue": "session-99"}},
        {"key": "user.id", "value": {"stringValue": "user-42"}}
      ]}]}]}]}"#;

#[test]
fn json_bytes_and_nested_bytes_match_protobuf_values() {
    let mut request: serde_json::Value = serde_json::from_str(DOC_EXPORT).unwrap();
    let attributes = &mut request["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["attributes"];
    *attributes = serde_json::json!([
        {"key":"bytes", "value":{"bytesValue":"aGVsbG8="}},
        {"key":"nested", "value":{"arrayValue":{"values":[
            {"kvlistValue":{"values":[{"key":"payload", "value":{"bytesValue":"-_8"}}]}}
        ]}}}
    ]);
    let spans = decode_json(&serde_json::to_vec(&request).unwrap()).unwrap();
    assert_eq!(
        spans[0].attributes["bytes"],
        AnyValue::Bytes(b"hello".to_vec())
    );
    assert_eq!(
        spans[0].attributes["nested"],
        AnyValue::Array(vec![AnyValue::KvList(vec![(
            "payload".into(),
            AnyValue::Bytes(vec![251, 255])
        )])])
    );
}

#[test]
fn malformed_known_json_fields_reject_the_request() {
    for body in [
        "[]",
        "null",
        "42",
        r#"{"resourceSpans":[{"scopeSpans":"invalid-array"}]}"#,
        r#"{"resourceSpans":[null]}"#,
        r#"{"resourceSpans":[{"resource":false}]}"#,
        r#"{"resourceSpans":[{"scopeSpans":[{"spans":[null]}]}]}"#,
    ] {
        assert!(decode_json(body.as_bytes()).is_err(), "accepted {body}");
    }
    for (field, value) in [
        ("name", serde_json::json!(12)),
        ("startTimeUnixNano", serde_json::json!("invalid")),
        ("endTimeUnixNano", serde_json::json!("18446744073709551616")),
        ("status", serde_json::json!({"code":"ERROR"})),
        (
            "attributes",
            serde_json::json!([{"key":42,"value":{"stringValue":"x"}}]),
        ),
        (
            "attributes",
            serde_json::json!([{"key":"x","value":{"bytesValue":"!!!"}}]),
        ),
        (
            "attributes",
            serde_json::json!([{"key":"x","value":{"intValue":"9223372036854775808"}}]),
        ),
        (
            "attributes",
            serde_json::json!([{"key":"x","value":{"stringValue":"x","boolValue":true}}]),
        ),
        (
            "attributes",
            serde_json::json!([{"key":"x","value":{"arrayValue":{"values":[null]}}}]),
        ),
        ("events", serde_json::json!({"name":"not-an-array"})),
    ] {
        let mut request: serde_json::Value = serde_json::from_str(DOC_EXPORT).unwrap();
        request["resourceSpans"][0]["scopeSpans"][0]["spans"][0][field] = value;
        assert!(
            decode_json(&serde_json::to_vec(&request).unwrap()).is_err(),
            "accepted bad {field}"
        );
    }
}

#[test]
fn invalid_ids_are_rejected_in_both_encodings() {
    for (field, values) in [
        (
            "traceId",
            vec!["0".repeat(32), "1".repeat(30), "g".repeat(32)],
        ),
        (
            "spanId",
            vec!["0".repeat(16), "1".repeat(14), "g".repeat(16)],
        ),
        (
            "parentSpanId",
            vec!["0".repeat(16), "1".repeat(14), "g".repeat(16)],
        ),
    ] {
        for value in values {
            let mut request: serde_json::Value = serde_json::from_str(DOC_EXPORT).unwrap();
            request["resourceSpans"][0]["scopeSpans"][0]["spans"][0][field] = value.into();
            assert!(
                decode_json(&serde_json::to_vec(&request).unwrap()).is_err(),
                "accepted bad {field}"
            );
        }
    }
    for (field, bytes) in [
        (0, vec![0; 16]),
        (0, vec![1; 15]),
        (1, vec![0; 8]),
        (1, vec![1; 7]),
        (2, vec![0; 8]),
        (2, vec![1; 7]),
    ] {
        let mut request =
            ExportTraceServiceRequest::decode(doc_export_protobuf().as_slice()).unwrap();
        let span = &mut request.resource_spans[0].scope_spans[0].spans[0];
        match field {
            0 => span.trace_id = bytes,
            1 => span.span_id = bytes,
            _ => span.parent_span_id = bytes,
        }
        assert!(
            decode_protobuf(&request.encode_to_vec()).is_err(),
            "accepted bad protobuf ID {field}"
        );
    }
}

#[test]
fn json_proto_defaults_and_numeric_boundaries_are_supported() {
    assert!(
        decode_json(br#"{"resourceSpans":null,"future":{"anything":true}}"#)
            .unwrap()
            .is_empty()
    );
    let mut request: serde_json::Value = serde_json::from_str(DOC_EXPORT).unwrap();
    let span = &mut request["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
    span["parentSpanId"] = serde_json::Value::Null;
    span["startTimeUnixNano"] = "18446744073709551615".into();
    span["endTimeUnixNano"] = "1.23e3".into();
    span["attributes"] = serde_json::json!([
        {"key":"min", "value":{"intValue":"-9223372036854775808"}},
        {"key":"max", "value":{"intValue":"9223372036854775807"}},
        {"key":"scaled", "value":{"intValue":"9007199254740993.0"}},
        {"key":"array", "value":{"arrayValue":{}}},
        {"key":"list", "value":{"kvlistValue":{"values":null}}},
        {"key":"empty", "value":{}},
        {"key":"future", "value":{"unknownValue":"ignored"}},
        {"key":"special", "value":{"doubleValue":"Infinity"}},
        {"key":"null-oneof", "value":{"intValue":null, "stringValue":"kept"}}
    ]);
    let spans = decode_json(&serde_json::to_vec(&request).unwrap()).unwrap();
    let span = &spans[0];
    assert_eq!(span.start_time_unix_nano, u64::MAX);
    assert_eq!(span.end_time_unix_nano, 1230);
    assert!(span.parent_span_id.is_empty());
    assert_eq!(span.attributes["min"], AnyValue::Int(i64::MIN));
    assert_eq!(span.attributes["max"], AnyValue::Int(i64::MAX));
    assert_eq!(
        span.attributes["scaled"],
        AnyValue::Int(9_007_199_254_740_993)
    );
    assert_eq!(span.attributes["array"], AnyValue::Array(Vec::new()));
    assert_eq!(span.attributes["list"], AnyValue::KvList(Vec::new()));
    assert!(!span.attributes.contains_key("empty"));
    assert!(!span.attributes.contains_key("future"));
    assert_eq!(span.attributes["special"], AnyValue::Double(f64::INFINITY));
    assert_eq!(span.attributes["null-oneof"], AnyValue::Str("kept".into()));
}

#[test]
fn decodes_the_doc_example() {
    let spans = decode_json(DOC_EXPORT.as_bytes()).unwrap();
    assert_eq!(spans.len(), 1);
    let s = &spans[0];

    assert_eq!(s.trace_id, "9f36cbb09e1e0d3dc63e363a6c9a5f1e");
    assert_eq!(s.span_id, "b7ad6b7169203331");
    assert_eq!(s.parent_span_id, "");
    assert_eq!(s.name, "llm-call");
    assert_eq!(s.start_time_unix_nano, 1_770_757_802_596_000_000);
    assert_eq!(s.end_time_unix_nano, 1_770_757_803_796_000_000);

    assert_eq!(
        s.resource_attributes.get("service.name"),
        Some(&AnyValue::Str("travel-agent".into()))
    );
    assert_eq!(s.scope_name.as_deref(), Some("test-sdk"));
    assert_eq!(s.scope_version.as_deref(), Some("1.0"));

    assert_eq!(
        s.attributes.get("gen_ai.usage.input_tokens"),
        Some(&AnyValue::Int(12))
    );
    assert_eq!(
        s.attributes.get("trace.session.id"),
        Some(&AnyValue::Str("session-99".into()))
    );
}

#[test]
fn decoded_span_converts_to_the_expected_row() {
    let spans = decode_json(DOC_EXPORT.as_bytes()).unwrap();
    let out = convert(&spans[0], 1_770_757_807_113_000);

    use spurdb::writer::sink::Value;
    let c = &out.record.columns;
    assert_eq!(c["type"], Value::Str("GENERATION".into()));
    assert_eq!(c["user_id"], Value::Str("user-42".into()));
    assert_eq!(c["provided_model_name"], Value::Str("gpt-4o".into()));
    assert_eq!(
        c["parent_span_id"],
        Value::Str("t-9f36cbb09e1e0d3dc63e363a6c9a5f1e".into())
    );
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("usage missing")
    };
    assert_eq!(usage.get("input"), Some(&12));
}

#[test]
fn flattens_multiple_resources_scopes_and_spans() {
    let body = r#"{"resourceSpans":[
      {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"svc-a"}}]},
       "scopeSpans":[
         {"scope":{"name":"s1"},"spans":[
           {"traceId":"00000000000000000000000000000001","spanId":"0000000000000001"},{"traceId":"00000000000000000000000000000002","spanId":"0000000000000002"}]},
         {"scope":{"name":"s2"},"spans":[{"traceId":"00000000000000000000000000000003","spanId":"0000000000000003"}]}]},
      {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"svc-b"}}]},
       "scopeSpans":[{"scope":{"name":"s3"},"spans":[{"traceId":"00000000000000000000000000000004","spanId":"0000000000000004"}]}]}]}"#;
    let spans = decode_json(body.as_bytes()).unwrap();
    assert_eq!(spans.len(), 4);

    assert_eq!(spans[0].scope_name.as_deref(), Some("s1"));
    assert_eq!(spans[2].scope_name.as_deref(), Some("s2"));
    assert_eq!(spans[3].scope_name.as_deref(), Some("s3"));
    assert_eq!(
        spans[0].resource_attributes.get("service.name"),
        Some(&AnyValue::Str("svc-a".into()))
    );
    assert_eq!(
        spans[3].resource_attributes.get("service.name"),
        Some(&AnyValue::Str("svc-b".into()))
    );
}

#[test]
fn decodes_every_any_value_arm() {
    let body = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
      "traceId":"00000000000000000000000000000001","spanId":"0000000000000001","attributes":[
        {"key":"s","value":{"stringValue":"txt"}},
        {"key":"b","value":{"boolValue":true}},
        {"key":"i","value":{"intValue":"42"}},
        {"key":"i_bare","value":{"intValue":42}},
        {"key":"d","value":{"doubleValue":1.5}},
        {"key":"arr","value":{"arrayValue":{"values":[
          {"stringValue":"x"},{"intValue":"7"}]}}},
        {"key":"kv","value":{"kvlistValue":{"values":[
          {"key":"inner","value":{"stringValue":"v"}}]}}}
      ]}]}]}]}"#;
    let s = &decode_json(body.as_bytes()).unwrap()[0];
    assert_eq!(s.attributes["s"], AnyValue::Str("txt".into()));
    assert_eq!(s.attributes["b"], AnyValue::Bool(true));
    assert_eq!(s.attributes["i"], AnyValue::Int(42));
    assert_eq!(
        s.attributes["i_bare"],
        AnyValue::Int(42),
        "tolerate a bare number"
    );
    assert_eq!(s.attributes["d"], AnyValue::Double(1.5));
    assert_eq!(
        s.attributes["arr"],
        AnyValue::Array(vec![AnyValue::Str("x".into()), AnyValue::Int(7)])
    );
    assert_eq!(
        s.attributes["kv"],
        AnyValue::KvList(vec![("inner".into(), AnyValue::Str("v".into()))])
    );
}

#[test]
fn rejects_spans_without_identity() {
    for (body, missing) in [
        (
            r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"spanId":"0000000000000001"}]}]}]}"#,
            "traceId",
        ),
        (
            r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000000001"}]}]}]}"#,
            "spanId",
        ),
        (
            r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"","spanId":"0000000000000001"}]}]}]}"#,
            "traceId",
        ),
    ] {
        let err = decode_json(body.as_bytes()).unwrap_err();
        assert!(
            matches!(err, DecodeError::Malformed(ref m) if m.contains(missing)),
            "expected {missing} rejection, got {err}"
        );
    }
}

#[test]
fn one_bad_span_fails_the_whole_batch() {
    let body = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[
      {"traceId":"00000000000000000000000000000001","spanId":"0000000000000001"},
      {"traceId":"00000000000000000000000000000002"}]}]}]}"#;
    assert!(decode_json(body.as_bytes()).is_err());
}

/// A newer SDK adding a field must not break write.
#[test]
fn unknown_fields_are_ignored() {
    let body = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
      "traceId":"00000000000000000000000000000001","spanId":"0000000000000001","futureField":{"nested":true},"events":[{"name":"e"}]
    }]}]}],"someTopLevelAddition":1}"#;
    let spans = decode_json(body.as_bytes()).unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].span_id, "0000000000000001");
}

#[test]
fn empty_and_absent_collections_are_not_errors() {
    for body in [
        r#"{}"#,
        r#"{"resourceSpans":[]}"#,
        r#"{"resourceSpans":[{"scopeSpans":[]}]}"#,
        r#"{"resourceSpans":[{"scopeSpans":[{"spans":[]}]}]}"#,
    ] {
        assert_eq!(
            decode_json(body.as_bytes()).unwrap().len(),
            0,
            "body: {body}"
        );
    }
}

#[test]
fn malformed_json_is_an_error_not_a_panic() {
    assert!(matches!(
        decode_json(b"not json").unwrap_err(),
        DecodeError::Json(_)
    ));
    assert!(decode_json(b"").is_err());
    assert!(matches!(
        decode_json(br#"{"resourceSpans":"nope"}"#).unwrap_err(),
        DecodeError::Malformed(_)
    ));
}

#[test]
fn status_is_carried_when_present() {
    let body = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
      "traceId":"00000000000000000000000000000001","spanId":"0000000000000001","status":{"code":2,"message":"boom"}}]}]}]}"#;
    let s = &decode_json(body.as_bytes()).unwrap()[0];
    assert_eq!(s.status_code, Some(2));
    assert_eq!(s.status_message.as_deref(), Some("boom"));
}

#[test]
fn content_type_dispatch() {
    assert_eq!(
        Encoding::from_content_type("application/json").unwrap(),
        Encoding::Json
    );
    assert_eq!(
        Encoding::from_content_type("application/JSON; charset=utf-8").unwrap(),
        Encoding::Json
    );
    assert_eq!(
        Encoding::from_content_type("application/x-protobuf").unwrap(),
        Encoding::Protobuf
    );
    assert!(matches!(
        Encoding::from_content_type("text/plain").unwrap_err(),
        DecodeError::UnsupportedContentType(_)
    ));
}

#[test]
fn malformed_protobuf_is_an_error_not_a_panic() {
    assert!(matches!(
        decode(b"\x0a\xff", Encoding::Protobuf).unwrap_err(),
        DecodeError::Protobuf(_)
    ));
    assert!(decode(DOC_EXPORT.as_bytes(), Encoding::Protobuf).is_err());
}

/// Omitted timestamps use the protobuf default; present values must be valid.
#[test]
fn timestamp_encodings() {
    let body = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[
      {"traceId":"00000000000000000000000000000001","spanId":"0000000000000001","startTimeUnixNano":"1770757802596000000"},
      {"traceId":"00000000000000000000000000000002","spanId":"0000000000000002","startTimeUnixNano":1770757802596000000},
      {"traceId":"00000000000000000000000000000003","spanId":"0000000000000003","startTimeUnixNano":null},
      {"traceId":"00000000000000000000000000000004","spanId":"0000000000000004"}]}]}]}"#;
    let spans = decode_json(body.as_bytes()).unwrap();
    assert_eq!(spans[0].start_time_unix_nano, 1_770_757_802_596_000_000);
    assert_eq!(spans[1].start_time_unix_nano, 1_770_757_802_596_000_000);
    assert_eq!(spans[2].start_time_unix_nano, 0);
    assert_eq!(spans[3].start_time_unix_nano, 0);
}

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as PbValue, AnyValue as PbAnyValue, InstrumentationScope, KeyValue,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{
    span::{Event as PbSpanEvent, SpanKind},
    ResourceSpans, ScopeSpans, Span as PbSpan, Status,
};
use prost::Message;
use spurdb::writer::decoder::decode_protobuf;

fn kv(key: &str, v: PbValue) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(PbAnyValue { value: Some(v) }),
        ..Default::default()
    }
}

fn doc_export_protobuf() -> Vec<u8> {
    let span = PbSpan {
        trace_id: hex_bytes("9f36cbb09e1e0d3dc63e363a6c9a5f1e"),
        span_id: hex_bytes("b7ad6b7169203331"),
        parent_span_id: vec![],
        name: "llm-call".into(),
        kind: SpanKind::Internal as i32,
        start_time_unix_nano: 1_770_757_802_596_000_000,
        end_time_unix_nano: 1_770_757_803_796_000_000,
        attributes: vec![
            kv(
                "gen_ai.request.model",
                PbValue::StringValue("gpt-4o".into()),
            ),
            kv("gen_ai.usage.input_tokens", PbValue::IntValue(12)),
            kv("gen_ai.usage.output_tokens", PbValue::IntValue(9)),
            kv(
                "trace.observation.type",
                PbValue::StringValue("generation".into()),
            ),
            kv(
                "trace.observation.input",
                PbValue::StringValue(r#"[{"role":"user","content":"What is spurdb?"}]"#.into()),
            ),
            kv(
                "trace.observation.output",
                PbValue::StringValue(r#"{"role":"assistant","content":"…"}"#.into()),
            ),
            kv(
                "trace.observation.metadata.region",
                PbValue::StringValue("us-west".into()),
            ),
            kv(
                "trace.session.id",
                PbValue::StringValue("session-99".into()),
            ),
            kv("user.id", PbValue::StringValue("user-42".into())),
        ],
        ..Default::default()
    };
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![
                    kv("service.name", PbValue::StringValue("travel-agent".into())),
                    kv(
                        "telemetry.sdk.language",
                        PbValue::StringValue("python".into()),
                    ),
                ],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "test-sdk".into(),
                    version: "1.0".into(),
                    ..Default::default()
                }),
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn hex_bytes(h: &str) -> Vec<u8> {
    (0..h.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn both_encodings_agree() {
    let from_json = decode(DOC_EXPORT.as_bytes(), Encoding::Json).unwrap();
    let from_proto = decode(&doc_export_protobuf(), Encoding::Protobuf).unwrap();

    assert_eq!(from_json.len(), 1);
    assert_eq!(from_proto.len(), 1);
    let (j, p) = (&from_json[0], &from_proto[0]);

    assert_eq!(
        j.trace_id, p.trace_id,
        "raw bytes must hex-encode to match JSON"
    );
    assert_eq!(j.span_id, p.span_id);
    assert_eq!(j.parent_span_id, p.parent_span_id);
    assert_eq!(j.name, p.name);
    assert_eq!(j.start_time_unix_nano, p.start_time_unix_nano);
    assert_eq!(j.end_time_unix_nano, p.end_time_unix_nano);
    assert_eq!(j.scope_name, p.scope_name);
    assert_eq!(j.scope_version, p.scope_version);
    assert_eq!(j.attributes, p.attributes);
    assert_eq!(j.resource_attributes, p.resource_attributes);
}

#[test]
fn both_encodings_produce_identical_rows() {
    let j = &decode(DOC_EXPORT.as_bytes(), Encoding::Json).unwrap()[0];
    let p = &decode(&doc_export_protobuf(), Encoding::Protobuf).unwrap()[0];
    let (rj, rp) = (convert(j, 42), convert(p, 42));
    assert_eq!(rj.record.columns, rp.record.columns);
    assert_eq!(rj.record.columns, rp.record.columns);
    assert_eq!(rj.record.key, rp.record.key);
}

#[test]
fn protobuf_ids_hex_encode_lowercase() {
    let s = &decode_protobuf(&doc_export_protobuf()).unwrap()[0];
    assert_eq!(s.trace_id, "9f36cbb09e1e0d3dc63e363a6c9a5f1e");
    assert_eq!(s.span_id, "b7ad6b7169203331");
    assert_eq!(s.parent_span_id, "");
}

#[test]
fn protobuf_rejects_spans_without_identity() {
    for (trace, span_id, missing) in [
        (vec![], vec![1u8; 8], "traceId"),
        (vec![1u8; 16], vec![], "spanId"),
    ] {
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![PbSpan {
                        trace_id: trace,
                        span_id,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let err = decode_protobuf(&req.encode_to_vec()).unwrap_err();
        assert!(
            matches!(err, DecodeError::Malformed(ref m) if m.contains(missing)),
            "expected {missing} rejection, got {err}"
        );
    }
}

#[test]
fn protobuf_decodes_every_any_value_arm() {
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![PbSpan {
                    trace_id: vec![1u8; 16],
                    span_id: vec![2u8; 8],
                    attributes: vec![
                        kv("s", PbValue::StringValue("txt".into())),
                        kv("b", PbValue::BoolValue(true)),
                        kv("i", PbValue::IntValue(42)),
                        kv("d", PbValue::DoubleValue(1.5)),
                        kv("bytes", PbValue::BytesValue(vec![0xde, 0xad])),
                    ],
                    status: Some(Status {
                        code: 2,
                        message: "boom".into(),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let s = &decode_protobuf(&req.encode_to_vec()).unwrap()[0];
    assert_eq!(s.attributes["s"], AnyValue::Str("txt".into()));
    assert_eq!(s.attributes["b"], AnyValue::Bool(true));
    assert_eq!(s.attributes["i"], AnyValue::Int(42));
    assert_eq!(s.attributes["d"], AnyValue::Double(1.5));
    assert_eq!(s.attributes["bytes"], AnyValue::Bytes(vec![0xde, 0xad]));
    assert_eq!(s.status_code, Some(2));
    assert_eq!(s.status_message.as_deref(), Some("boom"));
}

#[test]
fn empty_protobuf_request_yields_no_spans() {
    let empty = ExportTraceServiceRequest::default().encode_to_vec();
    assert_eq!(decode_protobuf(&empty).unwrap().len(), 0);
    assert_eq!(decode_protobuf(b"").unwrap().len(), 0);
}

#[test]
fn json_ids_are_case_normalised() {
    let body = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
        "traceId":"9F36CBB09E1E0D3DC63E363A6C9A5F1E",
        "spanId":"B7AD6B7169203331",
        "parentSpanId":"A1B2C3D4E5F60718",
        "name":"x","startTimeUnixNano":"1770757802596000000"
    }]}]}]}"#;
    let spans = decode(body, Encoding::Json).expect("decodes");
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].trace_id, "9f36cbb09e1e0d3dc63e363a6c9a5f1e");
    assert_eq!(spans[0].span_id, "b7ad6b7169203331");
}

#[test]
fn parent_span_id_is_case_normalised() {
    let body = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
        "traceId":"9F36CBB09E1E0D3DC63E363A6C9A5F1E",
        "spanId":"B7AD6B7169203331",
        "parentSpanId":"A1B2C3D4E5F60718",
        "name":"x","startTimeUnixNano":"1770757802596000000"
    }]}]}]}"#;
    let spans = decode(body, Encoding::Json).expect("decodes");
    assert_eq!(spans[0].parent_span_id, "a1b2c3d4e5f60718");
}

#[test]
fn span_events_fill_input_and_output_in_both_encodings() {
    use spurdb::writer::sink::Value;

    let json = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
        "traceId":"9f36cbb09e1e0d3dc63e363a6c9a5f1e",
        "spanId":"b7ad6b7169203331",
        "name":"chat",
        "events":[
            {"name":"gen_ai.user.message","attributes":[
                {"key":"content","value":{"stringValue":"hi"}}]},
            {"name":"gen_ai.choice","attributes":[
                {"key":"message","value":{"stringValue":"hello"}}]}
        ]
    }]}]}]}"#;
    let protobuf = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![PbSpan {
                    trace_id: hex_bytes("9f36cbb09e1e0d3dc63e363a6c9a5f1e"),
                    span_id: hex_bytes("b7ad6b7169203331"),
                    name: "chat".into(),
                    events: vec![
                        PbSpanEvent {
                            name: "gen_ai.user.message".into(),
                            attributes: vec![kv("content", PbValue::StringValue("hi".into()))],
                            ..Default::default()
                        },
                        PbSpanEvent {
                            name: "gen_ai.choice".into(),
                            attributes: vec![kv("message", PbValue::StringValue("hello".into()))],
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec();

    for spans in [
        decode(json, Encoding::Json).unwrap(),
        decode(&protobuf, Encoding::Protobuf).unwrap(),
    ] {
        let c = convert(&spans[0], 1).record.columns;
        assert_eq!(
            c["input"],
            Value::Str(r#"[{"event.name":"gen_ai.user.message","content":"hi"}]"#.into())
        );
        assert_eq!(
            c["output"],
            Value::Str(r#"{"event.name":"gen_ai.choice","message":"hello"}"#.into())
        );
    }
}
