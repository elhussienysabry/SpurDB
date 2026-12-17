// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Golden fixture: an OTLP span and the row `convert` must produce from it.

use spurdb::writer::convert::{convert, trace_root_id};
use spurdb::writer::otlp::{AnyValue, Span};
use spurdb::writer::sink::{Table, Value};

const TRACE: &str = "9f36cbb09e1e0d3dc63e363a6c9a5f1e";
const SPAN: &str = "b7ad6b7169203331";
fn doc_example_span() -> Span {
    let attrs: Vec<(&str, AnyValue)> = vec![
        ("gen_ai.request.model", AnyValue::Str("gpt-4o".into())),
        ("gen_ai.usage.input_tokens", AnyValue::Str("12".into())),
        ("gen_ai.usage.output_tokens", AnyValue::Str("9".into())),
        ("trace.observation.type", AnyValue::Str("generation".into())),
        (
            "trace.observation.input",
            AnyValue::Str(r#"[{"role":"user","content":"What is spurdb?"}]"#.into()),
        ),
        (
            "trace.observation.output",
            AnyValue::Str(r#"{"role":"assistant","content":"…"}"#.into()),
        ),
        (
            "trace.observation.metadata.region",
            AnyValue::Str("us-west".into()),
        ),
        ("trace.session.id", AnyValue::Str("session-99".into())),
        ("user.id", AnyValue::Str("user-42".into())),
    ];
    let resource: Vec<(&str, AnyValue)> = vec![
        ("service.name", AnyValue::Str("travel-agent".into())),
        ("telemetry.sdk.language", AnyValue::Str("python".into())),
    ];
    Span {
        trace_id: TRACE.into(),
        span_id: SPAN.into(),
        parent_span_id: String::new(),
        name: "llm-call".into(),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        end_time_unix_nano: 1_770_757_803_796_000_000,
        attributes: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        resource_attributes: std::sync::Arc::new(
            resource
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
        ),
        scope_name: Some("test-sdk".into()),
        scope_version: Some("1.0".into()),
        ..Default::default()
    }
}

fn s(cols: &spurdb::writer::sink::Columns, k: &str) -> String {
    match cols.get(k) {
        Some(Value::Str(v)) => v.clone(),
        other => panic!("{k}: expected Str, got {other:?}"),
    }
}

#[test]
fn trace_record_matches_doc_example() {
    let out = convert(&doc_example_span(), 1_770_757_807_113_000);
    let c = &out.record.columns;

    assert_eq!(s(c, "trace_id"), TRACE);
    assert_eq!(s(c, "span_id"), SPAN);
    assert_eq!(s(c, "parent_span_id"), format!("t-{TRACE}"));

    assert_eq!(s(c, "name"), "llm-call");
    assert_eq!(s(c, "type"), "GENERATION");
    assert_eq!(s(c, "user_id"), "user-42");
    assert_eq!(s(c, "session_id"), "session-99");
    assert_eq!(s(c, "provided_model_name"), "gpt-4o");
    assert_eq!(s(c, "service_name"), "travel-agent");
    assert_eq!(s(c, "telemetry_sdk_language"), "python");
    assert_eq!(s(c, "scope_name"), "test-sdk");

    assert_eq!(c["start_time"], Value::I64(1_770_757_802_596_000));
    assert_eq!(c["end_time"], Value::I64(1_770_757_803_796_000));

    assert_eq!(c["written_at"], Value::I64(1_770_757_807_113_000));

    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing")
    };
    assert_eq!(usage.get("input"), Some(&12));
    assert_eq!(usage.get("output"), Some(&9));
    assert_eq!(
        usage.get("total"),
        None,
        "provided_* keeps the client's raw values"
    );

    let Value::I64Map(final_usage) = &c["usage_details"] else {
        panic!("usage_details missing")
    };
    assert_eq!(final_usage.get("input"), Some(&12));
    assert_eq!(final_usage.get("output"), Some(&9));
    assert_eq!(final_usage.get("total"), Some(&21), "12 + 9, per the doc");

    assert!(
        !c.contains_key("cost_details"),
        "this span provides no cost, so there is nothing to promote"
    );
    assert!(
        !c.contains_key("usage_pricing_tier_name"),
        "pricing tiers need a catalog"
    );
}

#[test]
fn payload_columns_match_doc_example() {
    let out = convert(&doc_example_span(), 1_770_757_807_113_000);
    let c = &out.record.columns;

    assert_eq!(
        s(c, "input"),
        r#"[{"role":"user","content":"What is spurdb?"}]"#
    );
    assert_eq!(s(c, "output"), r#"{"role":"assistant","content":"…"}"#);
    assert_eq!(
        c["metadata"],
        Value::StrMap(std::collections::BTreeMap::from([(
            "region".into(),
            "us-west".into()
        )]))
    );
}

#[test]
fn the_record_key_is_trace_and_span() {
    let out = convert(&doc_example_span(), 1);
    assert_eq!(out.record.key.to_string(), format!("{TRACE}:{SPAN}"));
    assert_eq!(out.record.table, Table::Traces);
}

#[test]
fn conversion_is_deterministic() {
    let span = doc_example_span();
    let a = convert(&span, 42);
    let b = convert(&span, 42);
    assert_eq!(a.record.columns, b.record.columns);
}

#[test]
fn metadata_preserves_paths_values_and_sorted_keys() {
    let mut span = doc_example_span();
    for (k, v) in [
        ("trace.observation.metadata.user.plan", "pro"),
        ("trace.observation.metadata.alpha", "first"),
    ] {
        span.attributes.insert(k.into(), AnyValue::Str(v.into()));
    }
    let out = convert(&span, 1);
    assert_eq!(
        out.record.columns["metadata"],
        Value::StrMap(std::collections::BTreeMap::from([
            ("alpha".into(), "first".into()),
            ("region".into(), "us-west".into()),
            ("user.plan".into(), "pro".into())
        ]))
    );
    let Value::StrMap(metadata) = &out.record.columns["metadata"] else {
        panic!("metadata map");
    };
    assert_eq!(
        metadata.keys().map(String::as_str).collect::<Vec<_>>(),
        ["alpha", "region", "user.plan"]
    );
}

#[test]
fn parented_span_keeps_client_parent() {
    let mut span = doc_example_span();
    span.parent_span_id = "aaaaaaaaaaaaaaaa".into();
    let out = convert(&span, 1);
    assert_eq!(s(&out.record.columns, "parent_span_id"), "aaaaaaaaaaaaaaaa");
    assert_eq!(out.record.columns["is_app_root"], Value::Bool(false));
    assert_ne!(
        s(&out.record.columns, "parent_span_id"),
        trace_root_id(TRACE)
    );
}

#[test]
fn untyped_span_defaults_to_span() {
    let mut span = doc_example_span();
    span.attributes.remove("trace.observation.type");
    span.attributes.remove("gen_ai.request.model");
    let out = convert(&span, 1);
    assert_eq!(s(&out.record.columns, "type"), "SPAN");
}

#[test]
fn legacy_usage_keys_map_to_input_and_output() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    s.attributes
        .insert("gen_ai.usage.prompt_tokens".into(), AnyValue::Int(12));
    s.attributes
        .insert("gen_ai.usage.completion_tokens".into(), AnyValue::Int(5));

    let c = convert(&s, 1_000);
    let Some(Value::I64Map(usage)) = c.record.columns.get("provided_usage_details") else {
        panic!(
            "provided_usage_details missing: {:?}",
            c.record.columns.keys().collect::<Vec<_>>()
        );
    };
    assert_eq!(usage.get("input"), Some(&12), "prompt_tokens -> input");
    assert_eq!(usage.get("output"), Some(&5), "completion_tokens -> output");
    assert!(
        !usage.contains_key("prompt") && !usage.contains_key("completion"),
        "legacy names must not leak through: {usage:?}"
    );
}

#[test]
fn openinference_usage_and_cost_map_to_common_keys() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    for (k, v) in [
        ("llm.token_count.prompt", 12),
        ("llm.token_count.completion", 5),
        ("llm.token_count.total", 17),
    ] {
        s.attributes.insert(k.into(), AnyValue::Int(v));
    }
    s.attributes
        .insert("llm.cost.total".into(), AnyValue::Double(0.25));

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!(
            "provided_usage_details missing: {:?}",
            c.keys().collect::<Vec<_>>()
        );
    };
    assert_eq!(usage.get("input"), Some(&12));
    assert_eq!(usage.get("output"), Some(&5));
    assert_eq!(usage.get("total"), Some(&17));
    let Value::F64Map(cost) = &c["provided_cost_details"] else {
        panic!(
            "provided_cost_details missing: {:?}",
            c.keys().collect::<Vec<_>>()
        );
    };
    assert_eq!(cost.get("total"), Some(&0.25));
    let Value::F64Map(final_cost) = &c["cost_details"] else {
        panic!("cost_details missing: {:?}", c.keys().collect::<Vec<_>>());
    };
    assert_eq!(final_cost.get("total"), Some(&0.25));
}

#[test]
fn claude_code_usage_and_operation_cost_map_to_common_keys() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    s.attributes.insert("input_tokens".into(), AnyValue::Int(3));
    s.attributes
        .insert("output_tokens".into(), AnyValue::Int(4));
    s.attributes
        .insert("operation.cost".into(), AnyValue::Double(0.5));

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(usage.get("input"), Some(&3));
    assert_eq!(usage.get("output"), Some(&4));
    let Value::I64Map(final_usage) = &c["usage_details"] else {
        panic!("usage_details missing");
    };
    assert_eq!(final_usage.get("total"), Some(&7));
    let Value::F64Map(cost) = &c["cost_details"] else {
        panic!("cost_details missing");
    };
    assert_eq!(cost.get("total"), Some(&0.5));
}

#[test]
fn existing_usage_and_cost_sources_win() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    for (k, v) in [
        ("gen_ai.usage.input_tokens", AnyValue::Int(9)),
        ("llm.token_count.prompt", AnyValue::Int(1)),
        ("input_tokens", AnyValue::Int(2)),
        (
            "trace.observation.cost_details",
            AnyValue::Str(r#"{"total":0.25}"#.into()),
        ),
        ("llm.cost.total", AnyValue::Double(9.0)),
        ("operation.cost", AnyValue::Double(8.0)),
    ] {
        s.attributes.insert(k.into(), v);
    }

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(usage.get("input"), Some(&9));
    let Value::F64Map(cost) = &c["provided_cost_details"] else {
        panic!("provided_cost_details missing");
    };
    assert_eq!(cost.get("total"), Some(&0.25));
}

#[test]
fn explicit_usage_and_cost_objects_suppress_new_aliases() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    for (k, v) in [
        (
            "trace.observation.usage_details",
            AnyValue::Str(r#"{"input":100}"#.into()),
        ),
        ("llm.token_count.prompt", AnyValue::Int(1)),
        ("input_tokens", AnyValue::Int(2)),
        (
            "trace.observation.cost_details",
            AnyValue::Str(r#"{"total":0.25}"#.into()),
        ),
        ("llm.cost.total", AnyValue::Double(9.0)),
        ("operation.cost", AnyValue::Double(8.0)),
    ] {
        s.attributes.insert(k.into(), v);
    }

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(usage.get("input"), Some(&100));
    assert!(!usage.contains_key("output"));
    let Value::F64Map(cost) = &c["provided_cost_details"] else {
        panic!("provided_cost_details missing");
    };
    assert_eq!(cost.get("total"), Some(&0.25));
}

#[test]
fn openinference_usage_beats_claude_code_without_genai() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    for (k, v) in [
        ("llm.token_count.prompt", AnyValue::Int(7)),
        ("llm.token_count.completion", AnyValue::Int(4)),
        ("input_tokens", AnyValue::Int(9)),
        ("output_tokens", AnyValue::Int(6)),
    ] {
        s.attributes.insert(k.into(), v);
    }

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(usage.get("input"), Some(&7));
    assert_eq!(usage.get("output"), Some(&4));
    let Value::I64Map(final_usage) = &c["usage_details"] else {
        panic!("usage_details missing");
    };
    assert_eq!(final_usage.get("total"), Some(&11));
}

#[test]
fn llm_cost_total_beats_operation_cost_without_an_explicit_object() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    s.attributes
        .insert("llm.cost.total".into(), AnyValue::Double(0.5));
    s.attributes
        .insert("operation.cost".into(), AnyValue::Double(0.9));

    let c = convert(&s, 1_000).record.columns;
    let Value::F64Map(cost) = &c["provided_cost_details"] else {
        panic!("provided_cost_details missing");
    };
    assert_eq!(cost.get("total"), Some(&0.5));
}

#[test]
fn a_conflicting_openinference_total_does_not_mix_conventions() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    for (k, v) in [
        ("gen_ai.usage.prompt_tokens", AnyValue::Int(111)),
        ("gen_ai.usage.completion_tokens", AnyValue::Int(1201)),
        ("llm.token_count.total", AnyValue::Int(848)),
    ] {
        s.attributes.insert(k.into(), v);
    }

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(usage.get("input"), Some(&111));
    assert_eq!(usage.get("output"), Some(&1201));
    assert!(
        !usage.contains_key("total"),
        "a foreign total must not join GenAI buckets: {usage:?}"
    );
    let Value::I64Map(final_usage) = &c["usage_details"] else {
        panic!("usage_details missing");
    };
    assert_eq!(
        final_usage.get("total"),
        Some(&1312),
        "the total must match the stored buckets, not the other convention"
    );
}

#[test]
fn a_second_convention_fills_only_the_buckets_genai_left_out() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    for (k, v) in [
        ("gen_ai.usage.prompt_tokens", AnyValue::Int(10)),
        ("llm.token_count.completion", AnyValue::Int(4)),
        ("llm.token_count.total", AnyValue::Int(99)),
        ("input_tokens", AnyValue::Int(50)),
    ] {
        s.attributes.insert(k.into(), v);
    }

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(usage.get("input"), Some(&10));
    assert_eq!(usage.get("output"), Some(&4));
    assert!(!usage.contains_key("total"));
    let Value::I64Map(final_usage) = &c["usage_details"] else {
        panic!("usage_details missing");
    };
    assert_eq!(final_usage.get("total"), Some(&14));
}

#[test]
fn a_genai_total_suppresses_other_conventions() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    s.attributes
        .insert("gen_ai.usage.total_tokens".into(), AnyValue::Int(848));
    s.attributes
        .insert("llm.token_count.completion".into(), AnyValue::Int(1201));

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(
        usage,
        &std::collections::HashMap::from([("total".to_string(), 848)]),
        "the GenAI total must not gainsay another convention's output"
    );
}

#[test]
fn an_alias_total_suppresses_later_conventions() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    s.attributes
        .insert("llm.token_count.total".into(), AnyValue::Int(848));
    s.attributes
        .insert("output_tokens".into(), AnyValue::Int(1201));

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(
        usage,
        &std::collections::HashMap::from([("total".to_string(), 848)]),
        "Claude Code output must not join an OpenInference total"
    );
}

#[test]
fn a_malformed_explicit_object_falls_back_like_a_missing_one() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    for (k, v) in [
        (
            "trace.observation.usage_details",
            AnyValue::Str("{not json".into()),
        ),
        (
            "trace.observation.cost_details",
            AnyValue::Str("[1,2]".into()),
        ),
        ("llm.token_count.prompt", AnyValue::Int(5)),
        ("llm.cost.total", AnyValue::Double(0.25)),
    ] {
        s.attributes.insert(k.into(), v);
    }

    let c = convert(&s, 1_000).record.columns;
    let Value::I64Map(usage) = &c["provided_usage_details"] else {
        panic!("provided_usage_details missing");
    };
    assert_eq!(usage.get("input"), Some(&5));
    let Value::F64Map(cost) = &c["provided_cost_details"] else {
        panic!("provided_cost_details missing");
    };
    assert_eq!(cost.get("total"), Some(&0.25));
}

#[test]
fn usage_attributes_keep_only_non_negative_finite_counts() {
    let cases = [
        (AnyValue::Double(f64::NAN), None),
        (AnyValue::Double(f64::INFINITY), None),
        (AnyValue::Double(0.0), Some(0)),
        (AnyValue::Double(-0.5), None),
        (AnyValue::Double(3.9), Some(3)),
        (AnyValue::Int(0), Some(0)),
        (AnyValue::Int(-1), None),
        (
            AnyValue::Int(9_007_199_254_740_993),
            Some(9_007_199_254_740_993),
        ),
        (AnyValue::Str("7".into()), Some(7)),
    ];
    for (value, expected) in cases {
        let mut s = Span {
            trace_id: "t1".into(),
            span_id: "s1".into(),
            ..Default::default()
        };
        s.attributes
            .insert("gen_ai.usage.input_tokens".into(), value.clone());
        let c = convert(&s, 1_000);
        let input = match c.record.columns.get("provided_usage_details") {
            Some(Value::I64Map(usage)) => usage.get("input").copied(),
            _ => None,
        };
        assert_eq!(input, expected, "{value:?}");
    }
}

#[test]
fn colliding_usage_attributes_resolve_in_a_fixed_order() {
    type Attrs = &'static [(&'static str, i64)];
    let cases: &[(Attrs, &str, i64)] = &[
        (&[("input", 9), ("input_tokens", 2)], "input", 9),
        (&[("prompt_tokens", 12), ("input_tokens", 99)], "input", 12),
        (
            &[("input_tokens", 2), ("prompt_tokens", 9), ("input", 5)],
            "input",
            5,
        ),
        (&[("output", 4), ("completion_tokens", 5)], "output", 4),
        (
            &[("completion_tokens", 8), ("output_tokens", 6)],
            "output",
            8,
        ),
        (&[("total", 7), ("total_tokens", 8)], "total", 7),
        // A negative count is dropped, so the next name in the order supplies the value.
        (
            &[("input", -1), ("prompt_tokens", 4), ("input_tokens", 9)],
            "input",
            4,
        ),
    ];
    for (attrs, key, want) in cases {
        // Each map hashes with its own seed, so repeats cover both iteration orders.
        for _ in 0..64 {
            let mut s = Span {
                trace_id: "t1".into(),
                span_id: "s1".into(),
                ..Default::default()
            };
            for (name, n) in *attrs {
                s.attributes
                    .insert(format!("gen_ai.usage.{name}"), AnyValue::Int(*n));
            }
            let c = convert(&s, 1_000);
            let Some(Value::I64Map(usage)) = c.record.columns.get("provided_usage_details") else {
                panic!("provided_usage_details missing for {attrs:?}");
            };
            assert_eq!(usage.len(), 1, "{attrs:?} -> {usage:?}");
            assert_eq!(usage.get(*key), Some(want), "{attrs:?}");
        }
    }
}

#[test]
fn completion_start_time_accepts_rfc3339() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    s.attributes.insert(
        "trace.observation.completion_start_time".into(),
        AnyValue::Str("2026-08-24T12:34:56.123456Z".into()),
    );

    let c = convert(&s, 1_000);
    let got = c.record.columns.get("completion_start_time");
    assert!(
        matches!(got, Some(Value::I64(_))),
        "an ISO-8601 completion_start_time must be parsed, got {got:?}"
    );
}

#[test]
fn usage_map_keys_are_escaped() {
    let mut s = Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        ..Default::default()
    };
    s.attributes
        .insert(r#"gen_ai.usage.we"ird\x_tokens"#.into(), AnyValue::Int(7));

    let c = convert(&s, 1_000);
    let Some(Value::I64Map(usage)) = c.record.columns.get("provided_usage_details") else {
        panic!("provided_usage_details missing");
    };
    let batches = spurdb::writer::arrow_batch::build(std::slice::from_ref(&c.record)).unwrap();
    let col = batches[0]
        .batch
        .column_by_name("provided_usage_details")
        .expect("the column is written");
    let arr = col
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .expect("usage maps are JSON text");
    let json = arr.value(0);
    serde_json::from_str::<serde_json::Value>(json)
        .unwrap_or_else(|e| panic!("stored usage_details is not valid JSON: {e}\n{json}"));
    assert!(!usage.is_empty());
}

#[test]
fn conversion_borrows_existing_identity_and_scope_strings() {
    use spurdb::common::schema::col;
    use spurdb::writer::sink::RowOut;
    use std::collections::{BTreeMap, HashMap};

    struct BorrowCheck {
        expected: HashMap<usize, *const u8>,
        checked: usize,
    }
    impl RowOut for BorrowCheck {
        fn set_str(&mut self, col: usize, value: &str) {
            if let Some(pointer) = self.expected.get(&col) {
                assert_eq!(
                    value.as_ptr(),
                    *pointer,
                    "column {col} must borrow its source"
                );
                self.checked += 1;
            }
        }
        fn set_i64(&mut self, _: usize, _: i64) {}
        fn set_bool(&mut self, _: usize, _: bool) {}
        fn set_str_list(&mut self, _: usize, _: Vec<String>) {}
        fn set_str_map(&mut self, _: usize, _: BTreeMap<String, String>) {}
        fn set_i64_map(&mut self, _: usize, _: HashMap<String, i64>) {}
        fn set_f64_map(&mut self, _: usize, _: HashMap<String, f64>) {}
    }
    let mut span = doc_example_span();
    span.parent_span_id = "parent-span".into();
    let expected = [
        (col::TRACE_ID, span.trace_id.as_ptr()),
        (col::SPAN_ID, span.span_id.as_ptr()),
        (col::PARENT_SPAN_ID, span.parent_span_id.as_ptr()),
        (col::NAME, span.name.as_ptr()),
        (col::SCOPE_NAME, span.scope_name.as_ref().unwrap().as_ptr()),
        (
            col::SCOPE_VERSION,
            span.scope_version.as_ref().unwrap().as_ptr(),
        ),
    ]
    .into_iter()
    .collect();
    let mut out = BorrowCheck {
        expected,
        checked: 0,
    };
    spurdb::writer::convert::convert_into(&span, 1_770_757_807_113_000, &mut out);
    assert_eq!(out.checked, 6);
}
