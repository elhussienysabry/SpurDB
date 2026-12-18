// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `type`, `model_parameters`, `input` and `output` from third-party
//! instrumentation (OpenInference, GenAI semconv, Vercel AI SDK, ...).

use spurdb::writer::convert::convert;
use spurdb::writer::otlp::{AnyValue, Span, SpanEvent};
use spurdb::writer::sink::Value;

fn s(v: &str) -> AnyValue {
    AnyValue::Str(v.into())
}

fn span(attrs: &[(&str, AnyValue)]) -> Span {
    Span {
        trace_id: "9f36cbb09e1e0d3dc63e363a6c9a5f1e".into(),
        span_id: "b7ad6b7169203331".into(),
        name: "step".into(),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        end_time_unix_nano: 1_770_757_803_796_000_000,
        attributes: attrs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        ..Default::default()
    }
}

fn col(span: &Span, name: &str) -> Option<String> {
    match convert(span, 1).record.columns.get(name) {
        Some(Value::Str(v)) => Some(v.clone()),
        None | Some(Value::Null) => None,
        other => panic!("{name}: expected Str, got {other:?}"),
    }
}

fn ty(attrs: &[(&str, AnyValue)]) -> String {
    col(&span(attrs), "type").unwrap()
}

fn params(sp: &Span) -> Option<serde_json::Value> {
    col(sp, "model_parameters").map(|j| serde_json::from_str(&j).unwrap())
}

#[test]
fn openinference_span_kind() {
    for (kind, want) in [
        ("LLM", "GENERATION"),
        ("CHAIN", "CHAIN"),
        ("TOOL", "TOOL"),
        ("AGENT", "AGENT"),
        ("RETRIEVER", "RETRIEVER"),
        ("EMBEDDING", "EMBEDDING"),
    ] {
        assert_eq!(ty(&[("openinference.span.kind", s(kind))]), want, "{kind}");
    }
}

#[test]
fn genai_operation_name() {
    assert_eq!(ty(&[("gen_ai.operation.name", s("chat"))]), "GENERATION");
    assert_eq!(ty(&[("gen_ai.operation.name", s("execute_tool"))]), "TOOL");
    assert_eq!(ty(&[("gen_ai.operation.name", s("invoke_agent"))]), "AGENT");
    assert_eq!(ty(&[("gen_ai.tool.name", s("search"))]), "TOOL");
}

#[test]
fn claude_code_span_types() {
    for (span_type, want) in [
        ("claude_code.interaction", "AGENT"),
        ("claude_code.llm_request", "GENERATION"),
        ("claude_code.tool", "TOOL"),
        ("claude_code.tool.blocked_on_user", "TOOL"),
        ("claude_code.tool.execution", "TOOL"),
        ("claude_code.hook", "SPAN"),
    ] {
        assert_eq!(ty(&[("span.type", s(span_type))]), want, "{span_type}");
    }
    assert_eq!(
        ty(&[
            ("span.type", s("claude_code.tool.execution")),
            ("model", s("claude-opus-4-8")),
        ]),
        "TOOL",
        "an explicit Claude Code tool type beats the model fallback"
    );
}

#[test]
fn mappers_apply_in_priority_order() {
    let tool_with_model = [
        ("openinference.span.kind", s("TOOL")),
        ("llm.model_name", s("gpt-4o")),
    ];
    assert_eq!(ty(&tool_with_model), "TOOL");
    let explicit = [
        ("trace.observation.type", s("agent")),
        ("openinference.span.kind", s("LLM")),
    ];
    assert_eq!(ty(&explicit), "AGENT");
    let unknown = [
        ("trace.observation.type", s("weird")),
        ("openinference.span.kind", s("CHAIN")),
    ];
    assert_eq!(ty(&unknown), "CHAIN");
    assert_eq!(ty(&[("openinference.span.kind", s("NOPE"))]), "SPAN");
}

#[test]
fn model_attribute_alone_means_generation() {
    assert_eq!(ty(&[("llm.model_name", s("gpt-4o"))]), "GENERATION");
    assert_eq!(ty(&[("gen_ai.request.model", s(""))]), "SPAN");
    assert_eq!(ty(&[]), "SPAN");
}

#[test]
fn vercel_ai_sdk_operations() {
    let generate = [
        ("operation.name", s("ai.generateText.doGenerate my-fn")),
        ("ai.model.id", s("gpt-4o")),
    ];
    assert_eq!(ty(&generate), "GENERATION");
    assert_eq!(
        ty(&[
            ("ai.operationId", s("ai.embed.doEmbed")),
            ("ai.model.id", s("m"))
        ]),
        "EMBEDDING"
    );
    assert_eq!(ty(&[("operation.name", s("ai.toolCall search"))]), "TOOL");
    assert_eq!(
        ty(&[("operation.name", s("ai.generateText.doGenerate"))]),
        "SPAN"
    );
}

#[test]
fn livekit_spans_by_name() {
    let mut sp = span(&[]);
    sp.scope_name = Some("livekit-agents".into());
    sp.name = "function_tool".into();
    assert_eq!(col(&sp, "type").unwrap(), "TOOL");
    sp.name = "agent_turn".into();
    assert_eq!(col(&sp, "type").unwrap(), "AGENT");
}

#[test]
fn openinference_invocation_parameters() {
    let sp = span(&[(
        "llm.invocation_parameters",
        s(r#"{"temperature":0.7,"max_tokens":100,"top_p":1.0,"stop":["x"],"stream":false}"#),
    )]);
    let want = serde_json::json!({
        "temperature": 0.7, "max_tokens": 100, "top_p": 1, "stop": "[\"x\"]", "stream": "false"
    });
    assert_eq!(params(&sp), Some(want));
}

#[test]
fn explicit_parameters_win() {
    let sp = span(&[
        (
            "trace.observation.model.parameters",
            s(r#"{"temperature":"0.1"}"#),
        ),
        ("llm.invocation_parameters", s(r#"{"temperature":0.9}"#)),
    ]);
    assert_eq!(params(&sp), Some(serde_json::json!({"temperature": "0.1"})));
}

#[test]
fn genai_request_attributes_without_model() {
    let sp = span(&[
        ("gen_ai.request.model", s("gpt-4o")),
        ("gen_ai.request.temperature", AnyValue::Double(0.2)),
        ("gen_ai.request.max_tokens", AnyValue::Int(50)),
        ("llm.invocation_parameters.max_tokens", AnyValue::Int(60)),
    ]);
    assert_eq!(
        params(&sp),
        Some(serde_json::json!({"temperature": 0.2, "max_tokens": 60}))
    );
    assert_eq!(
        params(&span(&[("gen_ai.request.model", s("gpt-4o"))])),
        None
    );
}

#[test]
fn vercel_ai_parameters_fill_nulls() {
    let mut sp = span(&[
        ("gen_ai.request.temperature", AnyValue::Double(0.5)),
        (
            "gen_ai.response.finish_reasons",
            AnyValue::Array(vec![s("stop"), s("length")]),
        ),
        (
            "trace.observation.model.parameters",
            s(r#"{"mode":"json"}"#),
        ),
    ]);
    sp.scope_name = Some("ai".into());
    let p = params(&sp).unwrap();
    assert_eq!(p["temperature"], "0.5");
    assert_eq!(p["finishReason"], "stop,length");
    assert_eq!(p["mode"], "json");
    assert!(p["maxSteps"].is_null());
}

fn payload(sp: &Span, name: &str) -> Option<String> {
    match convert(sp, 1).record.columns.get(name) {
        Some(Value::Str(v)) => Some(v.clone()),
        None | Some(Value::Null) => None,
        other => panic!("{name}: expected Str, got {other:?}"),
    }
}

fn io(sp: &Span) -> (Option<String>, Option<String>) {
    (payload(sp, "input"), payload(sp, "output"))
}

fn json(s: Option<String>) -> serde_json::Value {
    serde_json::from_str(&s.unwrap()).unwrap()
}

#[test]
fn openinference_values_stored_verbatim() {
    let raw_in =
        r#"{"messages": [{"role":"user","content":"why is the job slow?"}], "b": 1, "a": 2}"#;
    let sp = span(&[
        ("input.value", s(raw_in)),
        ("output.value", s("it is skewed")),
    ]);
    assert_eq!(io(&sp), (Some(raw_in.into()), Some("it is skewed".into())));
}

#[test]
fn explicit_input_wins_and_output_falls_back() {
    let sp = span(&[
        ("trace.observation.input", s("tr-in")),
        ("input.value", s("oi-in")),
        ("output.value", s("oi-out")),
    ]);
    assert_eq!(io(&sp), (Some("tr-in".into()), Some("oi-out".into())));
}

#[test]
fn earlier_framework_wins() {
    let sp = span(&[("mlflow.spanInputs", s("ml")), ("input.value", s("oi"))]);
    assert_eq!(io(&sp), (Some("ml".into()), None));
    assert_eq!(io(&span(&[])), (None, None));
}

#[test]
fn openinference_message_attributes_rebuild_as_arrays() {
    let sp = span(&[
        ("llm.input_messages.0.message.role", s("system")),
        ("llm.input_messages.0.message.content", s("be brief")),
        ("llm.input_messages.1.message.role", s("user")),
        ("llm.output_messages.0.message.content", s("ok")),
    ]);
    let (i, o) = io(&sp);
    assert_eq!(
        json(i),
        serde_json::json!([
            {"message": {"role": "system", "content": "be brief"}},
            {"message": {"role": "user"}}
        ])
    );
    assert_eq!(json(o), serde_json::json!([{"message": {"content": "ok"}}]));
}

#[test]
fn key_path_conflicts_are_dropped() {
    let sp = span(&[
        ("gen_ai.prompt.a", s("leaf")),
        ("gen_ai.prompt.a.b", s("deeper")),
        ("gen_ai.prompt.__proto__.x", s("bad")),
    ]);
    assert_eq!(json(io(&sp).0), serde_json::json!({"a": "leaf"}));
}

#[test]
fn genai_messages_get_system_instructions() {
    let sp = span(&[
        (
            "gen_ai.input.messages",
            s(r#"[{"role":"user","content":"hi"}]"#),
        ),
        (
            "gen_ai.system_instructions",
            s(r#"[{"type":"text","content":"be brief"}]"#),
        ),
    ]);
    assert_eq!(
        payload(&sp, "input").unwrap(),
        r#"[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]"#
    );
}

#[test]
fn vercel_ai_response_with_tool_calls() {
    let mut sp = span(&[
        ("ai.prompt.messages", s("[]")),
        ("ai.response.text", s("done")),
        ("ai.response.toolCalls", s("[]")),
    ]);
    sp.scope_name = Some("ai".into());
    assert_eq!(
        io(&sp),
        (
            Some("[]".into()),
            Some(r#"{"role":"assistant","content":"done","tool_calls":"[]"}"#.into())
        )
    );
}

#[test]
fn livekit_turn_combines_instructions_and_user_input() {
    let sp = span(&[
        ("lk.pii.instructions", s("be kind")),
        ("lk.user_input", s("hello")),
        ("lk.response.text", s("hi")),
    ]);
    let (i, o) = io(&sp);
    assert_eq!(
        json(i),
        serde_json::json!([{"role": "system", "content": "be kind"}, {"role": "user", "content": "hello"}])
    );
    assert_eq!(o.as_deref(), Some("hi"));
}

#[test]
fn logfire_events_split_choice_from_input() {
    let events = r#"[{"event.name":"gen_ai.user.message","content":"q"},{"event.name":"gen_ai.choice","message":"a"}]"#;
    let (i, o) = io(&span(&[("events", s(events))]));
    assert_eq!(
        json(i),
        serde_json::json!([{"event.name": "gen_ai.user.message", "content": "q"}])
    );
    assert_eq!(
        json(o),
        serde_json::json!({"event.name": "gen_ai.choice", "message": "a"})
    );
}

#[test]
fn parsed_parameters_keep_source_key_order() {
    let sp = span(&[("llm.invocation_parameters", s(r#"{"b":1,"a":2}"#))]);
    assert_eq!(
        col(&sp, "model_parameters").as_deref(),
        Some(r#"{"b":1,"a":2}"#)
    );
}

fn event(name: &str, attrs: &[(&str, AnyValue)]) -> SpanEvent {
    SpanEvent {
        name: name.into(),
        attributes: attrs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        ..Default::default()
    }
}

#[test]
fn genai_span_events_fill_input_and_output() {
    let mut sp = span(&[]);
    sp.events = vec![
        event("gen_ai.system.message", &[("content", s("be brief"))]),
        event("gen_ai.user.message", &[("content", s("why?"))]),
        event("gen_ai.assistant.message", &[("content", s("because"))]),
        event(
            "gen_ai.choice",
            &[("index", AnyValue::Int(0)), ("finish_reason", s("stop"))],
        ),
        event("retry", &[]),
    ];

    let (i, o) = io(&sp);
    assert_eq!(
        json(i),
        serde_json::json!([
            {"event.name": "gen_ai.system.message", "content": "be brief"},
            {"event.name": "gen_ai.user.message", "content": "why?"}
        ])
    );
    assert_eq!(
        json(o),
        serde_json::json!([
            {"event.name": "gen_ai.assistant.message", "content": "because"},
            {"event.name": "gen_ai.choice", "index": 0, "finish_reason": "stop"}
        ])
    );
}

#[test]
fn span_events_fill_only_the_missing_side_and_lose_to_attributes() {
    let mut sp = span(&[("input.value", s("attribute input"))]);
    sp.events = vec![
        event("gen_ai.user.message", &[("content", s("event input"))]),
        event("gen_ai.choice", &[("message", s("event output"))]),
    ];

    let (i, o) = io(&sp);
    assert_eq!(i.as_deref(), Some("attribute input"));
    assert_eq!(
        json(o),
        serde_json::json!({"event.name": "gen_ai.choice", "message": "event output"})
    );
}

#[test]
fn an_event_attribute_cannot_overwrite_the_event_name() {
    let mut sp = span(&[]);
    sp.events = vec![event(
        "gen_ai.user.message",
        &[("event.name", s("spoofed")), ("content", s("why?"))],
    )];

    let input = json(io(&sp).0);
    assert_eq!(input[0]["event.name"], "gen_ai.user.message");
    assert_eq!(input[0]["content"], "why?");
}

#[test]
fn non_message_span_events_do_not_fill_input_or_output() {
    let mut sp = span(&[]);
    sp.events = vec![event("retry", &[("attempt", AnyValue::Int(2))])];
    assert_eq!(io(&sp), (None, None));
}
