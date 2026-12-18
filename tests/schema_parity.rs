// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `convert`, `src/common/schema.rs`, the written Parquet and `docs/storage-and-data-models.md` agree
//! on names, types and order. [`EXPECTED`] is the contract.

mod support;

use spurdb::writer::arrow_batch::Kind;
use spurdb::writer::convert::convert;
use spurdb::writer::otlp::{AnyValue, Span};
use spurdb::writer::sink::Value;
use std::collections::{BTreeMap, HashMap, HashSet};

const EXPECTED: &[(&str, &str)] = &[
    ("trace_id", "string"),
    ("span_id", "string"),
    ("parent_span_id", "string"),
    ("start_time", "timestamp"),
    ("end_time", "timestamp"),
    ("written_at", "timestamp"),
    ("event_bytes", "int64"),
    ("completion_start_time", "timestamp"),
    ("cost_details", "json"),
    ("environment", "string"),
    ("is_app_root", "bool"),
    ("observation_level", "string"),
    ("model_parameters", "string"),
    ("name", "string"),
    ("prompt_name", "string"),
    ("prompt_version", "int64"),
    ("provided_cost_details", "json"),
    ("provided_model_name", "string"),
    ("provided_usage_details", "json"),
    ("release", "string"),
    ("scope_name", "string"),
    ("scope_version", "string"),
    ("service_name", "string"),
    ("service_version", "string"),
    ("session_id", "string"),
    ("status_message", "string"),
    ("tags", "list<string>"),
    ("telemetry_sdk_language", "string"),
    ("telemetry_sdk_name", "string"),
    ("telemetry_sdk_version", "string"),
    ("trace_name", "string"),
    ("type", "string"),
    ("usage_details", "json"),
    ("user_id", "string"),
    ("version", "string"),
    ("input", "string"),
    ("output", "string"),
    ("metadata", "Map<String, String>"),
    ("attributes", "Map<String, String>"),
    ("resource_attributes", "Map<String, String>"),
    ("scope_attributes", "Map<String, String>"),
    ("events", "string"),
    ("provider_name", "string"),
];

const NOT_FROM_CONVERT: &[(&str, &str)] = &[
    // Only the HTTP layer knows the body size.
    ("event_bytes", "set at the endpoint, from the body size"),
];

/// Never written on write: it keeps the ack path cheap.
const ENRICHMENT: &[(&str, &str)] = &[("total_cost", "pricing catalog")];

fn expected() -> HashMap<&'static str, &'static str> {
    EXPECTED.iter().copied().collect()
}

fn documented_columns() -> BTreeMap<String, String> {
    include_str!("../docs/storage-and-data-models.md")
        .split_once("## Trace Table Schema\n")
        .expect("data model includes the output schema reference")
        .1
        .split("\n## ")
        .next()
        .unwrap()
        .lines()
        .filter_map(|l| {
            let (name, rest) = l.strip_prefix("| `")?.split_once('`')?;
            let ty = rest.strip_prefix(" | ")?.split(" |").nth(1)?.trim();
            Some((
                name.to_string(),
                ty.replace("&lt;", "<").replace("&gt;", ">"),
            ))
        })
        .filter(|(n, _)| !n.starts_with("SPURDB_"))
        .collect()
}

fn kind_for(ty: &str) -> Kind {
    match ty {
        "string" => Kind::Str,
        "int64" | "timestamp" => Kind::I64,
        "bool" => Kind::Bool,
        "list<string>" => Kind::StrList,
        "Map<String, String>" => Kind::StrMap,
        "json" => Kind::JsonMap,
        other => panic!("docs/storage-and-data-models.md type {other:?} has no mapping"),
    }
}

fn span() -> Span {
    let attrs: Vec<(&str, AnyValue)> = vec![
        ("trace.observation.type", AnyValue::Str("generation".into())),
        ("trace.observation.level", AnyValue::Str("DEFAULT".into())),
        ("trace.environment", AnyValue::Str("production".into())),
        ("gen_ai.request.model", AnyValue::Str("gpt-4o".into())),
        (
            "trace.observation.model.parameters",
            AnyValue::Str(r#"{"temperature":0.7}"#.into()),
        ),
        ("gen_ai.usage.input_tokens", AnyValue::Str("12".into())),
        ("trace.observation.input", AnyValue::Str("hi".into())),
        ("trace.observation.output", AnyValue::Str("hello".into())),
        (
            "trace.observation.metadata.region",
            AnyValue::Str("us-west".into()),
        ),
        (
            "trace.observation.cost_details",
            AnyValue::Str(r#"{"input":0.00003}"#.into()),
        ),
        (
            "trace.observation.completion_start_time",
            AnyValue::Int(1_770_757_803_000_000_000),
        ),
        ("trace.session.id", AnyValue::Str("s-1".into())),
        ("user.id", AnyValue::Str("u-1".into())),
        ("trace.name", AnyValue::Str("chat".into())),
        (
            "trace.tags",
            AnyValue::Array(vec![AnyValue::Str("prod".into())]),
        ),
        ("trace.release", AnyValue::Str("v1.2.3".into())),
        ("trace.version", AnyValue::Str("2".into())),
        (
            "trace.observation.prompt.name",
            AnyValue::Str("greet".into()),
        ),
        ("trace.observation.prompt.version", AnyValue::Int(3)),
        ("gen_ai.provider.name", AnyValue::Str("openai".into())),
    ];
    let resource: Vec<(&str, AnyValue)> = vec![
        ("service.name", AnyValue::Str("agent".into())),
        ("service.version", AnyValue::Str("1.0.0".into())),
        ("telemetry.sdk.name", AnyValue::Str("opentelemetry".into())),
        ("telemetry.sdk.language", AnyValue::Str("python".into())),
        ("telemetry.sdk.version", AnyValue::Str("1.29.0".into())),
    ];
    Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        name: "llm-call".into(),
        status_message: Some("ok".into()),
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
        scope_attributes: std::sync::Arc::new(
            [("team".to_string(), AnyValue::Str("agents".into()))]
                .into_iter()
                .collect(),
        ),
        events: vec![spurdb::writer::otlp::SpanEvent {
            time_unix_nano: 1_770_757_803_000_000_000,
            name: "first-token".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn emitted() -> HashMap<&'static str, Value> {
    let c = convert(&span(), 1_000);
    c.record
        .columns
        .iter()
        .map(|(k, v)| (k, v.clone()))
        .collect()
}

#[test]
fn expected_columns_match_docs_schema_md() {
    let want: BTreeMap<String, String> = EXPECTED
        .iter()
        .map(|(n, t)| (n.to_string(), t.to_string()))
        .collect();
    assert_eq!(documented_columns(), want);
    assert_eq!(EXPECTED.len(), 43, "V1 trace table width");
    let documented_order: Vec<&str> = include_str!("../docs/storage-and-data-models.md")
        .split_once("| Column | Subfield | Type | Description |\n")
        .unwrap()
        .1
        .lines()
        .skip(1)
        .take_while(|line| line.starts_with('|'))
        .filter_map(|line| {
            line.strip_prefix("| `")?
                .split_once('`')
                .map(|(name, _)| name)
        })
        .collect();
    assert_eq!(
        documented_order,
        EXPECTED.iter().map(|(name, _)| *name).collect::<Vec<_>>()
    );
}

#[test]
fn expected_columns_match_the_pinned_schema() {
    let pinned: Vec<(&str, Kind)> = spurdb::common::schema::v1().to_vec();
    let want: Vec<(&str, Kind)> = EXPECTED.iter().map(|(n, t)| (*n, kind_for(t))).collect();
    assert_eq!(pinned, want);
}

#[test]
fn every_column_we_emit_is_expected() {
    let known = expected();
    let unknown: Vec<&str> = emitted()
        .keys()
        .copied()
        .filter(|k| !known.contains_key(k))
        .collect();
    assert!(unknown.is_empty(), "columns not in EXPECTED: {unknown:?}");
}

#[test]
fn every_expected_column_is_emitted_or_explained() {
    let emitted = emitted();
    let explained: HashSet<&str> = NOT_FROM_CONVERT.iter().map(|(n, _)| *n).collect();
    let missing: Vec<&str> = EXPECTED
        .iter()
        .map(|(n, _)| *n)
        .filter(|n| !emitted.contains_key(n) && !explained.contains(n))
        .collect();
    assert!(
        missing.is_empty(),
        "expected columns neither emitted nor explained: {missing:?}"
    );
}

#[test]
fn emitted_values_match_the_documented_types() {
    let types = expected();
    for (name, value) in emitted() {
        let ty = types[name];
        let ok = match value {
            Value::Str(_) => ty == "string",
            Value::I64(_) => ty == "int64" || ty == "timestamp",
            Value::Bool(_) => ty == "bool",
            Value::StrList(_) => ty == "list<string>",
            Value::StrMap(_) => ty == "Map<String, String>",
            Value::I64Map(_) | Value::F64Map(_) => ty == "json",
            Value::F64(_) => false,
            Value::Null => true,
        };
        assert!(
            ok,
            "{name}: emitted {value:?} but docs/storage-and-data-models.md says {ty}"
        );
    }
}

#[test]
fn enrichment_columns_are_never_emitted() {
    let emitted = emitted();
    let known = expected();
    for (name, why) in ENRICHMENT.iter().chain(NOT_FROM_CONVERT) {
        assert!(
            !emitted.contains_key(*name),
            "{name} should not be emitted by convert ({why})"
        );
    }
    for (name, _) in ENRICHMENT {
        assert!(!known.contains_key(*name), "{name} is not an output column");
    }
}

/// No reader-side default fills these in.
#[test]
fn columns_with_defaults_are_populated() {
    let emitted = emitted();
    assert_eq!(emitted["environment"], Value::Str("production".into()));
}

// A wrong attribute source still populates the column; only these tests catch it.

fn minimal(attrs: Vec<(&str, AnyValue)>) -> Span {
    Span {
        trace_id: "t1".into(),
        span_id: "s1".into(),
        name: "call".into(),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        attributes: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        resource_attributes: std::sync::Arc::new(Default::default()),
        ..Default::default()
    }
}

fn col(span: &Span, name: &str) -> Option<Value> {
    convert(span, 1).record.columns.get(name).cloned()
}

#[test]
fn model_name_follows_the_documented_precedence() {
    let all = vec![
        ("model", AnyValue::Str("last".into())),
        ("llm.model_name", AnyValue::Str("sixth".into())),
        ("gen_ai.request.model", AnyValue::Str("fourth".into())),
        ("ai.model.id", AnyValue::Str("third".into())),
        ("gen_ai.response.model", AnyValue::Str("second".into())),
        (
            "trace.observation.model.name",
            AnyValue::Str("first".into()),
        ),
    ];
    assert_eq!(
        col(&minimal(all.clone()), "provided_model_name"),
        Some(Value::Str("first".into()))
    );
    assert_eq!(
        col(&minimal(all[..5].to_vec()), "provided_model_name"),
        Some(Value::Str("second".into()))
    );
    assert_eq!(
        col(
            &minimal(vec![(
                "gen_ai.request.model",
                AnyValue::Str("fourth".into())
            )]),
            "provided_model_name"
        ),
        Some(Value::Str("fourth".into()))
    );
}

#[test]
fn compat_aliases_lose_to_primary_keys() {
    let s = minimal(vec![
        ("user.id", AnyValue::Str("primary".into())),
        ("trace.user.id", AnyValue::Str("compat".into())),
        ("session.id", AnyValue::Str("primary-session".into())),
        ("trace.session.id", AnyValue::Str("compat-session".into())),
    ]);
    assert_eq!(col(&s, "user_id"), Some(Value::Str("primary".into())));
    assert_eq!(
        col(&s, "session_id"),
        Some(Value::Str("primary-session".into()))
    );

    let s = minimal(vec![
        ("trace.user.id", AnyValue::Str("compat".into())),
        ("trace.session.id", AnyValue::Str("compat-session".into())),
    ]);
    assert_eq!(col(&s, "user_id"), Some(Value::Str("compat".into())));
    assert_eq!(
        col(&s, "session_id"),
        Some(Value::Str("compat-session".into()))
    );
}

#[test]
fn level_falls_back_to_span_status() {
    let explicit = minimal(vec![(
        "trace.observation.level",
        AnyValue::Str("DEBUG".into()),
    )]);
    assert_eq!(
        col(&explicit, "observation_level"),
        Some(Value::Str("DEBUG".into()))
    );

    let mut errored = minimal(vec![]);
    errored.status_code = Some(2);
    assert_eq!(
        col(&errored, "observation_level"),
        Some(Value::Str("ERROR".into()))
    );

    let mut both = minimal(vec![(
        "trace.observation.level",
        AnyValue::Str("WARNING".into()),
    )]);
    both.status_code = Some(2);
    assert_eq!(
        col(&both, "observation_level"),
        Some(Value::Str("WARNING".into()))
    );

    assert_eq!(
        col(&minimal(vec![]), "observation_level"),
        Some(Value::Str("DEFAULT".into()))
    );
}

#[test]
fn environment_checks_resource_attributes_too() {
    let mut s = minimal(vec![]);
    std::sync::Arc::make_mut(&mut s.resource_attributes).insert(
        "deployment.environment.name".into(),
        AnyValue::Str("staging".into()),
    );
    assert_eq!(col(&s, "environment"), Some(Value::Str("staging".into())));

    let mut s = minimal(vec![("trace.environment", AnyValue::Str("prod".into()))]);
    std::sync::Arc::make_mut(&mut s.resource_attributes).insert(
        "deployment.environment".into(),
        AnyValue::Str("staging".into()),
    );
    assert_eq!(col(&s, "environment"), Some(Value::Str("prod".into())));

    assert_eq!(
        col(&minimal(vec![]), "environment"),
        Some(Value::Str("default".into()))
    );
}

#[test]
fn status_message_attribute_wins() {
    let mut s = minimal(vec![(
        "trace.observation.status_message",
        AnyValue::Str("from attribute".into()),
    )]);
    s.status_message = Some("from span".into());
    assert_eq!(
        col(&s, "status_message"),
        Some(Value::Str("from attribute".into()))
    );

    let mut s = minimal(vec![]);
    s.status_message = Some("from span".into());
    assert_eq!(
        col(&s, "status_message"),
        Some(Value::Str("from span".into()))
    );
}

#[test]
fn version_falls_back_to_service_version() {
    let mut s = minimal(vec![]);
    std::sync::Arc::make_mut(&mut s.resource_attributes)
        .insert("service.version".into(), AnyValue::Str("1.2.3".into()));
    assert_eq!(col(&s, "version"), Some(Value::Str("1.2.3".into())));
    assert_eq!(col(&s, "release"), None, "release has no such fallback");

    let mut s = minimal(vec![("trace.version", AnyValue::Str("explicit".into()))]);
    std::sync::Arc::make_mut(&mut s.resource_attributes)
        .insert("service.version".into(), AnyValue::Str("1.2.3".into()));
    assert_eq!(col(&s, "version"), Some(Value::Str("explicit".into())));
}

#[test]
fn prompt_prefers_the_observation_scoped_key() {
    let s = minimal(vec![
        (
            "trace.observation.prompt.name",
            AnyValue::Str("scoped".into()),
        ),
        ("trace.prompt.name", AnyValue::Str("compat".into())),
    ]);
    assert_eq!(col(&s, "prompt_name"), Some(Value::Str("scoped".into())));

    let s = minimal(vec![("trace.prompt.name", AnyValue::Str("compat".into()))]);
    assert_eq!(col(&s, "prompt_name"), Some(Value::Str("compat".into())));
}

/// A JSON object attribute, not dotted sub-keys.
#[test]
fn cost_details_is_a_json_object() {
    let s = minimal(vec![(
        "trace.observation.cost_details",
        AnyValue::Str(r#"{"input":0.00003,"output":0.00009}"#.into()),
    )]);
    let Some(Value::F64Map(costs)) = col(&s, "provided_cost_details") else {
        panic!("expected a cost map")
    };
    assert_eq!(costs.get("input"), Some(&0.00003));
    assert_eq!(costs.get("output"), Some(&0.00009));

    let s = minimal(vec![(
        "trace.observation.cost_details",
        AnyValue::Str("not json".into()),
    )]);
    assert_eq!(col(&s, "provided_cost_details"), None);

    let s = minimal(vec![(
        "trace.observation.cost_details",
        AnyValue::Str(r#"{"input":1.7e308,"output":1.7e308}"#.into()),
    )]);
    assert_eq!(cost(&s), None, "a non-finite total is left unpromoted");
    let Some(Value::F64Map(provided)) = col(&s, "provided_cost_details") else {
        panic!("expected the provided cost map to survive")
    };
    assert_eq!(provided.get("input"), Some(&1.7e308));
    assert_eq!(provided.get("output"), Some(&1.7e308));
}

fn usage(span: &Span) -> HashMap<String, i64> {
    match col(span, "usage_details") {
        Some(Value::I64Map(m)) => m,
        other => panic!("expected usage_details map, got {other:?}"),
    }
}

fn cost(span: &Span) -> Option<HashMap<String, f64>> {
    match col(span, "cost_details") {
        Some(Value::F64Map(m)) => Some(m),
        None => None,
        other => panic!("expected cost_details map, got {other:?}"),
    }
}

#[test]
fn usage_details_attribute_beats_gen_ai_fallback() {
    let s = minimal(vec![
        (
            "trace.observation.usage_details",
            AnyValue::Str(r#"{"input":100,"output":50}"#.into()),
        ),
        ("gen_ai.usage.input_tokens", AnyValue::Str("1".into())),
    ]);
    let u = usage(&s);
    assert_eq!(u.get("input"), Some(&100), "the attribute should win");

    let s = minimal(vec![
        ("gen_ai.usage.input_tokens", AnyValue::Str("12".into())),
        ("gen_ai.usage.output_tokens", AnyValue::Str("9".into())),
    ]);
    let u = usage(&s);
    assert_eq!(u.get("input"), Some(&12));
    assert_eq!(u.get("output"), Some(&9));
}

#[test]
fn usage_total_is_summed_over_all_buckets() {
    let s = minimal(vec![(
        "trace.observation.usage_details",
        AnyValue::Str(r#"{"input":100,"output":50,"cache_read":25}"#.into()),
    )]);
    assert_eq!(usage(&s).get("total"), Some(&175));
}

/// Not corrected: buckets can be genuinely additive.
#[test]
fn client_supplied_usage_total_is_never_overwritten() {
    let s = minimal(vec![(
        "trace.observation.usage_details",
        AnyValue::Str(r#"{"input":100,"output":50,"total":999}"#.into()),
    )]);
    assert_eq!(usage(&s).get("total"), Some(&999));
}

#[test]
fn usage_values_are_normalized() {
    let s = minimal(vec![(
        "trace.observation.usage_details",
        AnyValue::Str(r#"{"input":100,"bad":-5,"worse":"abc","null_one":null}"#.into()),
    )]);
    let u = usage(&s);
    assert_eq!(u.get("input"), Some(&100));
    assert_eq!(u.get("bad"), None, "negative values are dropped");
    assert_eq!(u.get("worse"), None, "non-numeric values are dropped");
    assert_eq!(u.get("null_one"), None, "nulls are dropped");
    assert_eq!(u.get("total"), Some(&100));
}

#[test]
fn provided_and_final_usage_stay_distinct() {
    let s = minimal(vec![(
        "trace.observation.usage_details",
        AnyValue::Str(r#"{"input":100,"output":50}"#.into()),
    )]);
    let Some(Value::I64Map(provided)) = col(&s, "provided_usage_details") else {
        panic!("provided missing")
    };
    assert_eq!(provided.get("total"), None, "provided must stay untouched");
    assert_eq!(usage(&s).get("total"), Some(&150));
}

/// Summing arbitrary cost buckets could double-count.
#[test]
fn cost_total_is_derived_only_for_input_output() {
    let s = minimal(vec![(
        "trace.observation.cost_details",
        AnyValue::Str(r#"{"input":0.00003,"output":0.00009}"#.into()),
    )]);
    let c = cost(&s).expect("input+output should promote");
    assert!((c["total"] - 0.00012).abs() < 1e-12);

    let s = minimal(vec![(
        "trace.observation.cost_details",
        AnyValue::Str(r#"{"input":0.00003,"output":0.00009,"cache":0.00001}"#.into()),
    )]);
    assert!(cost(&s).is_none(), "unsummable buckets should not promote");
    assert!(col(&s, "provided_cost_details").is_some());
}

#[test]
fn client_supplied_cost_total_promotes_any_buckets() {
    let s = minimal(vec![(
        "trace.observation.cost_details",
        AnyValue::Str(r#"{"input":0.1,"cache":0.2,"total":0.35}"#.into()),
    )]);
    let c = cost(&s).expect("an explicit total always promotes");
    assert!((c["total"] - 0.35).abs() < 1e-12);
    assert!((c["cache"] - 0.2).abs() < 1e-12);
}

#[test]
fn no_usage_attributes_means_no_usage_columns() {
    let s = minimal(vec![]);
    assert_eq!(col(&s, "usage_details"), None);
    assert_eq!(col(&s, "provided_usage_details"), None);
    assert_eq!(col(&s, "cost_details"), None);
}

#[test]
fn normal_values_pass_through() {
    let span = minimal(vec![(
        "trace.observation.input",
        AnyValue::Str("hello".into()),
    )]);
    assert_eq!(col(&span, "input"), Some(Value::Str("hello".into())));
}

#[test]
fn default_conversion_preserves_large_input_output_and_metadata() {
    let big = "x".repeat(3 * 1024 * 1024);
    let s = minimal(vec![
        ("trace.observation.input", AnyValue::Str(big.clone())),
        ("trace.observation.output", AnyValue::Str(big.clone())),
        (
            "trace.observation.metadata.large",
            AnyValue::Str(big.clone()),
        ),
    ]);
    let c = convert(&s, 1);
    assert_eq!(
        c.record.columns.get("input"),
        Some(&Value::Str(big.clone()))
    );
    assert_eq!(
        c.record.columns.get("output"),
        Some(&Value::Str(big.clone()))
    );
    assert_eq!(
        c.record.columns.get("metadata"),
        Some(&Value::StrMap(std::collections::BTreeMap::from([(
            "large".into(),
            big
        )])))
    );
}

/// Not an assertion: run with `--ignored --nocapture` to regenerate the schema table.
#[test]
#[ignore]
fn dump_column_schema() {
    let mut out: Vec<String> = Vec::new();
    let c = convert(&span(), 1);
    for (table, cols) in [("traces", &c.record.columns)] {
        let mut names: Vec<_> = cols.iter().collect();
        names.sort_by_key(|(k, _)| *k);
        for (k, v) in names {
            let kind = match v {
                Value::Null => "Null",
                Value::Bool(_) => "Bool",
                Value::I64(_) => "I64",
                Value::F64(_) => "F64",
                Value::Str(_) => "Str",
                Value::StrList(_) => "StrList",
                Value::StrMap(_) => "StrMap",
                Value::I64Map(_) => "I64Map",
                Value::F64Map(_) => "F64Map",
            };
            out.push(format!("{table}|    (\"{k}\", Kind::{kind}),"));
        }
    }
    std::fs::write("/tmp/spurdb_schema.txt", out.join("\n")).unwrap();
}

fn expected_arrow(ty: &str) -> arrow::datatypes::DataType {
    use arrow::datatypes::{DataType, Field, TimeUnit};
    match ty {
        "Map<String, String>" => spurdb::common::schema::metadata_type(),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "list<string>" => DataType::List(std::sync::Arc::new(Field::new(
            "item",
            DataType::Utf8,
            true,
        ))),
        "string" | "json" => DataType::Utf8,
        "bool" => DataType::Boolean,
        "int64" => DataType::Int64,
        other => panic!("docs/storage-and-data-models.md type {other:?} has no Arrow mapping"),
    }
}

fn written_schema() -> Vec<(String, arrow::datatypes::DataType)> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use support::TestParquetWriter;

    // Unique per call: two tests share this, and a shared directory raced.
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "spurdb-parity-{}-{}",
        std::process::id(),
        N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let mut sink = TestParquetWriter::new(&dir);
    let c = convert(&span(), 1_770_757_802_596_000);
    sink.append(&[c.record]).expect("append");
    sink.flush().expect("flush");

    let mut out = Vec::new();
    let mut files = Vec::new();
    let mut stack = vec![dir.clone()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).expect("output dir").flatten() {
            if entry.path().is_dir() {
                stack.push(entry.path());
            } else {
                files.push(entry.path());
            }
        }
    }
    for path in files {
        if path.extension().and_then(|e| e.to_str()) != Some("parquet") {
            continue;
        }
        let file = std::fs::File::open(&path).expect("open parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).expect("read parquet");
        let properties = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .expect("V1 metadata");
        assert!(properties.iter().any(|entry| entry.key
            == spurdb::common::schema::VERSION_METADATA_KEY
            && entry.value.as_deref() == Some("V1")));
        let schema = reader.schema().clone();
        assert_eq!(schema.fields().len(), 43);
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            EXPECTED.iter().map(|(name, _)| *name).collect::<Vec<_>>()
        );
        assert!(schema.fields().iter().all(|field| field.is_nullable()));
        for f in schema.fields() {
            out.push((f.name().clone(), f.data_type().clone()));
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(!out.is_empty(), "no parquet written");
    out
}

#[test]
fn parquet_column_types_match_the_documented_schema() {
    let declared = expected();

    let mut wrong = Vec::new();
    for (name, actual) in written_schema() {
        let Some(ty) = declared.get(name.as_str()) else {
            panic!("wrote column {name:?} that EXPECTED does not list");
        };
        let want = expected_arrow(ty);
        if actual != want {
            wrong.push(format!("  {name}: {ty} -> want {want:?}, wrote {actual:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "parquet types drifted from docs/storage-and-data-models.md:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn every_timestamp_column_is_written_as_a_timestamp() {
    use arrow::datatypes::{DataType, TimeUnit};
    let written: HashMap<String, DataType> = written_schema().into_iter().collect();

    for (name, ty) in EXPECTED {
        if *ty != "timestamp" {
            continue;
        }
        let Some(actual) = written.get(*name) else {
            continue; // not emitted on the write path; covered by the tests above
        };
        assert_eq!(
            actual,
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            "{name} is a timestamp in docs/storage-and-data-models.md but {actual:?} in parquet"
        );
    }
}

/// Explicit strings are stored verbatim, other kinds as JSON text, and each side falls back to the SDK alone.
#[test]
fn explicit_input_output_storage_by_value_kind() {
    let input = |span: &Span| col(span, "input");
    let output = |span: &Span| col(span, "output");
    let s = |v: &str| Some(Value::Str(v.into()));

    let span = minimal(vec![
        (
            "trace.observation.input",
            AnyValue::Str("plain \"text\"".into()),
        ),
        ("trace.observation.output", AnyValue::Int(7)),
    ]);
    assert_eq!(input(&span), s("plain \"text\""));
    assert_eq!(output(&span), s("7"));

    let span = minimal(vec![
        (
            "trace.observation.input",
            AnyValue::KvList(vec![("a".into(), AnyValue::Int(1))]),
        ),
        (
            "trace.observation.output",
            AnyValue::Bytes(vec![0xab, 0x01]),
        ),
    ]);
    assert_eq!(input(&span), s(r#"{"a":1}"#));
    assert_eq!(output(&span), s("ab01"));

    let span = minimal(vec![
        ("trace.observation.input", AnyValue::Str(String::new())),
        (
            "gcp.vertex.agent.llm_request",
            AnyValue::Str("sdk-in".into()),
        ),
        (
            "gcp.vertex.agent.llm_response",
            AnyValue::Str("sdk-out".into()),
        ),
    ]);
    assert_eq!(input(&span), s(""), "an explicit empty input still wins");
    assert_eq!(
        output(&span),
        s("sdk-out"),
        "the other side falls back to the SDK"
    );
}
