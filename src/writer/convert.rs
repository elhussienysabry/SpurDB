// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! One OTLP span to one complete trace-table record; columns in `docs/storage-and-data-models.md`.
//! No catalog enrichment on the ack path.

use crate::writer::otlp::{AnyValue, Attrs, Span};
use crate::writer::sink::RowOut;
#[cfg(any(test, feature = "test-util"))]
use crate::writer::sink::{RecordKey, SpanRecord, Table};
use std::collections::HashMap;

type Key = &'static str;

const ENVIRONMENT: Key = "trace.environment";
const USER_ID: Key = "trace.user.id";
const SESSION_ID: Key = "trace.session.id";
const TRACE_NAME: Key = "trace.name";
const TRACE_TAGS: Key = "trace.tags";
const RELEASE: Key = "trace.release";
const VERSION: Key = "trace.version";
const OBSERVATION_TYPE: Key = "trace.observation.type";
const OBSERVATION_LEVEL: Key = "trace.observation.level";
const OBSERVATION_STATUS_MESSAGE: Key = "trace.observation.status_message";
const OBSERVATION_INPUT: Key = "trace.observation.input";
const OBSERVATION_OUTPUT: Key = "trace.observation.output";
const OBSERVATION_MODEL: Key = "trace.observation.model.name";
const OBSERVATION_MODEL_PARAMETERS: Key = "trace.observation.model.parameters";
const OBSERVATION_USAGE: Key = "trace.observation.usage_details";
const OBSERVATION_COST: Key = "trace.observation.cost_details";
const OPENINFERENCE_USAGE: &[(&str, &str)] = &[
    ("llm.token_count.prompt", "input"),
    ("llm.token_count.completion", "output"),
    ("llm.token_count.total", "total"),
];
const CLAUDE_USAGE: &[(&str, &str)] = &[("input_tokens", "input"), ("output_tokens", "output")];
const COST_TOTAL_KEYS: &[Key] = &["llm.cost.total", "operation.cost"];
const OBSERVATION_COMPLETION_START: Key = "trace.observation.completion_start_time";
const OBSERVATION_PROMPT_NAME: Key = "trace.observation.prompt.name";
const OBSERVATION_PROMPT_VERSION: Key = "trace.observation.prompt.version";
const PROMPT_NAME: Key = "trace.prompt.name";
const PROMPT_VERSION: Key = "trace.prompt.version";
const METADATA_PREFIX: Key = "trace.observation.metadata.";

const ENVIRONMENT_KEYS: &[Key] = &[
    ENVIRONMENT,
    "deployment.environment.name",
    "deployment.environment",
];
const USER_KEYS: &[Key] = &["user.id", USER_ID];
const SESSION_KEYS: &[Key] = &["session.id", SESSION_ID, "gen_ai.conversation.id"];
const MODEL_KEYS: &[Key] = &[
    OBSERVATION_MODEL,
    "gen_ai.response.model",
    "ai.model.id",
    "gen_ai.request.model",
    "llm.response.model",
    "llm.model_name",
    "model",
];
const PROMPT_NAME_KEYS: &[Key] = &[OBSERVATION_PROMPT_NAME, PROMPT_NAME];
const PROMPT_VERSION_KEYS: &[Key] = &[OBSERVATION_PROMPT_VERSION, PROMPT_VERSION];
const PROVIDER_KEYS: &[Key] = &["gen_ai.provider.name", "gen_ai.system", "ai.model.provider"];

fn attr(attrs: &Attrs, key: Key) -> Option<&AnyValue> {
    attrs.get(key)
}

fn str_key(attrs: &Attrs, key: Key) -> Option<String> {
    attr(attrs, key).map(AnyValue::as_column_string)
}

/// Parentless spans get `t-<trace_id>` as parent: the only server-minted ID.
pub fn trace_root_id(trace_id: &str) -> String {
    format!("t-{trace_id}")
}

pub fn nanos_to_micros(nanos: u64) -> i64 {
    (nanos / 1_000) as i64
}

#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone)]
pub struct ConvertedSpan {
    pub record: SpanRecord,
}

fn completion_start_micros(v: &AnyValue) -> Option<i64> {
    if let Some(nanos) = v.as_i64() {
        return Some(nanos / 1_000);
    }
    let AnyValue::Str(s) = v else { return None };
    Some(
        chrono::DateTime::parse_from_rfc3339(s)
            .ok()?
            .timestamp_micros(),
    )
}

#[cfg(any(test, feature = "test-util"))]
pub fn convert(span: &Span, written_at_micros: i64) -> ConvertedSpan {
    let key = RecordKey {
        trace_id: span.trace_id.clone(),
        span_id: span.span_id.clone(),
    };
    let mut columns = crate::writer::sink::Columns::new();
    convert_into(span, written_at_micros, &mut columns);
    ConvertedSpan {
        record: SpanRecord {
            key,
            table: Table::Traces,
            written_at_micros,
            columns,
        },
    }
}

pub fn convert_into<O: RowOut>(span: &Span, written_at_micros: i64, out: &mut O) {
    use crate::common::schema::col;
    let start = nanos_to_micros(span.start_time_unix_nano);

    out.set_str(col::TRACE_ID, &span.trace_id);
    out.set_str(col::SPAN_ID, &span.span_id);
    if span.parent_span_id.is_empty() {
        out.set_string(col::PARENT_SPAN_ID, trace_root_id(&span.trace_id));
    } else {
        out.set_str(col::PARENT_SPAN_ID, &span.parent_span_id);
    }
    out.set_bool(col::IS_APP_ROOT, span.parent_span_id.is_empty());

    out.set_i64(col::START_TIME, start);
    if span.end_time_unix_nano > 0 {
        out.set_i64(col::END_TIME, nanos_to_micros(span.end_time_unix_nano));
    }

    out.set_str(col::NAME, &span.name);
    out.set_string(col::TYPE, observation_type(span));
    if let Some(msg) = str_key(&span.attributes, OBSERVATION_STATUS_MESSAGE)
        .or_else(|| span.status_message.clone())
    {
        out.set_string(col::STATUS_MESSAGE, msg);
    }
    out.set_string(
        col::OBSERVATION_LEVEL,
        str_key(&span.attributes, OBSERVATION_LEVEL)
            .map(|l| l.to_uppercase())
            .unwrap_or_else(|| {
                if span.status_code == Some(2) {
                    "ERROR".into()
                } else {
                    "DEFAULT".into()
                }
            }),
    );
    let environment = ENVIRONMENT_KEYS
        .iter()
        .find_map(|k| {
            str_attr(&span.attributes, k).or_else(|| str_attr(&span.resource_attributes, k))
        })
        .unwrap_or_else(|| "default".into());
    out.set_string(col::ENVIRONMENT, environment);

    // Often only on the root; backfill is the reader's job.
    for (col, keys) in [
        (col::USER_ID, USER_KEYS),
        (col::SESSION_ID, SESSION_KEYS),
        (col::TRACE_NAME, &[TRACE_NAME][..]),
    ] {
        if let Some(v) = keys.iter().find_map(|k| str_attr(&span.attributes, k)) {
            out.set_string(col, v);
        }
    }
    if let Some(AnyValue::Array(tags)) = attr(&span.attributes, TRACE_TAGS) {
        out.set_str_list(
            col::TAGS,
            tags.iter().map(|t| t.as_column_string()).collect(),
        );
    }

    if let Some(v) = str_key(&span.attributes, RELEASE) {
        out.set_string(col::RELEASE, v);
    }
    if let Some(v) = str_key(&span.attributes, VERSION)
        .or_else(|| str_attr(&span.resource_attributes, "service.version"))
    {
        out.set_string(col::VERSION, v);
    }

    if let Some(v) = model_parameters(span) {
        out.set_string(col::MODEL_PARAMETERS, v);
    }

    if let Some(t) =
        attr(&span.attributes, OBSERVATION_COMPLETION_START).and_then(completion_start_micros)
    {
        out.set_i64(col::COMPLETION_START_TIME, t);
    }

    // Precedence is list order.
    for key in MODEL_KEYS {
        if let Some(m) = str_attr(&span.attributes, key) {
            out.set_string(col::PROVIDED_MODEL_NAME, m);
            break;
        }
    }
    for key in PROMPT_NAME_KEYS {
        if let Some(p) = str_key(&span.attributes, key) {
            out.set_string(col::PROMPT_NAME, p);
            break;
        }
    }
    for key in PROMPT_VERSION_KEYS {
        if let Some(v) = attr(&span.attributes, key).and_then(|v| v.as_i64()) {
            out.set_i64(col::PROMPT_VERSION, v);
            break;
        }
    }

    let usage = usage_map(&span.attributes);
    if !usage.is_empty() {
        out.set_i64_map(col::USAGE_DETAILS, promote_usage(&usage));
        out.set_i64_map(col::PROVIDED_USAGE_DETAILS, usage);
    }
    let cost = cost_map(&span.attributes);
    if !cost.is_empty() {
        if let Some(promoted) = promote_cost(&cost) {
            out.set_f64_map(col::COST_DETAILS, promoted);
        }
        out.set_f64_map(col::PROVIDED_COST_DETAILS, cost);
    }

    if let Some(svc) = str_attr(&span.resource_attributes, "service.name") {
        out.set_string(col::SERVICE_NAME, svc);
    }
    if let Some(v) = str_attr(&span.resource_attributes, "service.version") {
        out.set_string(col::SERVICE_VERSION, v);
    }
    if let Some(lang) = str_attr(&span.resource_attributes, "telemetry.sdk.language") {
        out.set_string(col::TELEMETRY_SDK_LANGUAGE, lang);
    }
    if let Some(v) = str_attr(&span.resource_attributes, "telemetry.sdk.version") {
        out.set_string(col::TELEMETRY_SDK_VERSION, v);
    }
    if let Some(n) = &span.scope_name {
        out.set_str(col::SCOPE_NAME, n);
    }
    if let Some(v) = &span.scope_version {
        out.set_str(col::SCOPE_VERSION, v);
    }

    if let Some(n) = str_attr(&span.resource_attributes, "telemetry.sdk.name") {
        out.set_string(col::TELEMETRY_SDK_NAME, n);
    }

    out.set_i64(col::WRITTEN_AT, written_at_micros);

    let (input, output) = input_output(span);
    for (col, value) in [(col::INPUT, input), (col::OUTPUT, output)] {
        match value {
            Some(Payload::Str(s)) => out.set_str(col, s),
            Some(Payload::Json(v)) => out.set_string(col, payload_string(v)),
            None => {}
        }
    }
    let metadata = metadata_map(&span.attributes);
    if !metadata.is_empty() {
        out.set_str_map(col::METADATA, metadata);
    }

    for key in PROVIDER_KEYS {
        if let Some(p) = str_key(&span.attributes, key) {
            out.set_string(col::PROVIDER_NAME, p);
            break;
        }
    }
    let residual = attribute_map(
        span.attributes
            .iter()
            .filter(|(key, _)| !key.starts_with(METADATA_PREFIX) && !is_flat_attribute(key)),
    );
    if !residual.is_empty() {
        out.set_str_map(col::ATTRIBUTES, residual);
    }
    for (col, attrs) in [
        (col::RESOURCE_ATTRIBUTES, &*span.resource_attributes),
        (col::SCOPE_ATTRIBUTES, &*span.scope_attributes),
    ] {
        if !attrs.is_empty() {
            out.set_str_map(col, attribute_map(attrs.iter()));
        }
    }
    if !span.events.is_empty() {
        out.set_string(col::EVENTS, events_json(&span.events));
    }
}

// Filter all payload candidates, including aliases that lost precedence.
fn is_flat_attribute(key: &str) -> bool {
    if [
        ENVIRONMENT_KEYS,
        USER_KEYS,
        SESSION_KEYS,
        MODEL_KEYS,
        PROMPT_NAME_KEYS,
        PROMPT_VERSION_KEYS,
        PROVIDER_KEYS,
    ]
    .iter()
    .any(|keys| keys.contains(&key))
    {
        return true;
    }
    matches!(
        key,
        TRACE_NAME
            | RELEASE
            | VERSION
            | OBSERVATION_STATUS_MESSAGE
            | OBSERVATION_INPUT
            | OBSERVATION_OUTPUT
            | "ai.prompt.messages"
            | "ai.prompt"
            | "ai.toolCall.args"
            | "ai.response.text"
            | "ai.result.text"
            | "ai.toolCall.result"
            | "ai.response.object"
            | "ai.result.object"
            | "ai.response.toolCalls"
            | "ai.result.toolCalls"
            | "genkit:input"
            | "genkit:output"
            | "gcp.vertex.agent.llm_request"
            | "gcp.vertex.agent.llm_response"
            | "gcp.vertex.agent.tool_call_args"
            | "gcp.vertex.agent.tool_response"
            | "prompt"
            | "all_messages_events"
            | "events"
            | "lk.input_text"
            | "lk.user_transcript"
            | "lk.chat_ctx"
            | "lk.user_input"
            | "lk.function_tool.output"
            | "lk.response.text"
            | "lk.pii.input_text"
            | "lk.pii.user_transcript"
            | "lk.pii.chat_ctx"
            | "lk.pii.user_input"
            | "lk.pii.instructions"
            | "lk.pii.function_tool.arguments"
            | "lk.pii.function_tool.output"
            | "lk.pii.response.text"
            | "lk.pii.response.function_calls"
            | "mlflow.spanInputs"
            | "mlflow.spanOutputs"
            | "traceloop.entity.input"
            | "traceloop.entity.output"
            | "input.value"
            | "output.value"
            | "final_result"
            | "pydantic_ai.all_messages"
            | "gen_ai.system_instructions"
            | "input"
            | "output"
            | "gen_ai.input.messages"
            | "gen_ai.output.messages"
            | "gen_ai.tool.call.arguments"
            | "gen_ai.tool.call.result"
            | "flue.turn.input"
            | "flue.turn.output"
            | "flue.tool.arguments"
            | "flue.tool.result"
            | "flue.task.prompt"
            | "flue.task.result"
            | "flue.operation.result"
            | "flue.workflow.payload"
            | "flue.workflow.result"
            | "tool_arguments"
            | "tool_response"
    ) || [
        "gen_ai.prompt",
        "gen_ai.completion",
        "llm.input_messages",
        "llm.output_messages",
    ]
    .iter()
    .any(|prefix| {
        key == *prefix
            || key
                .strip_prefix(prefix)
                .is_some_and(|suffix| suffix.starts_with('.'))
    })
}

/// Every attribute, encoded like `metadata`: scalars as text, structures as JSON, bytes as hex.
fn attribute_map<'a>(
    attrs: impl Iterator<Item = (&'a String, &'a AnyValue)>,
) -> std::collections::BTreeMap<String, String> {
    attrs
        .map(|(k, v)| (k.clone(), v.as_column_string()))
        .collect()
}

/// A JSON array in wire order. serde_json preserves insertion order here, so
/// attribute keys are sorted explicitly to keep conversion deterministic.
fn events_json(events: &[crate::writer::otlp::SpanEvent]) -> String {
    use serde_json::{json, Map, Value};
    let items: Vec<Value> = events
        .iter()
        .map(|e| {
            let attributes: Map<String, Value> = sorted(&e.attributes)
                .into_iter()
                .map(|(k, v)| (k.clone(), v.to_json()))
                .collect();
            let mut event = json!({
                "time": event_time(e.time_unix_nano),
                "name": e.name,
                "attributes": attributes,
            });
            if e.dropped_attributes_count > 0 {
                event["dropped_attributes_count"] = e.dropped_attributes_count.into();
            }
            event
        })
        .collect();
    Value::Array(items).to_string()
}

/// RFC 3339 in UTC with nanoseconds, so the event time round-trips exactly.
fn event_time(nanos: u64) -> String {
    let secs = (nanos / 1_000_000_000) as i64;
    let sub = (nanos % 1_000_000_000) as u32;
    chrono::DateTime::from_timestamp(secs, sub)
        .map(|t| t.format("%Y-%m-%dT%H:%M:%S%.9fZ").to_string())
        .unwrap_or_default()
}

fn str_attr(attrs: &Attrs, key: &str) -> Option<String> {
    attrs.get(key).map(|v| v.as_column_string())
}

/// The first mapper that yields a type wins; none means SPAN.
fn observation_type(span: &Span) -> String {
    let a = &span.attributes;
    let lookup = |key: &str, table: &[(&str, &'static str)]| {
        let v = str_meaningful(a, key)?;
        table.iter().find(|(from, _)| *from == v).map(|(_, to)| *to)
    };
    let has = |key: &&str| a.get(*key).is_some_and(meaningful);

    str_meaningful(a, OBSERVATION_TYPE)
        .and_then(|t| {
            let t = t.to_lowercase();
            DIRECT_TYPES
                .iter()
                .find(|(from, _)| *from == t)
                .map(|(_, to)| *to)
        })
        .or_else(|| lookup("openinference.span.kind", OPENINFERENCE_TYPES))
        .or_else(|| lookup("gen_ai.operation.name", GENAI_OPERATION_TYPES))
        .or_else(|| lookup("genkit:metadata:subtype", GENKIT_TYPES))
        .or_else(|| vercel_ai_type(a))
        .or_else(|| {
            ["gen_ai.tool.name", "gen_ai.tool.call.id"]
                .iter()
                .any(has)
                .then_some("TOOL")
        })
        .or_else(|| {
            if ["flue.tool.name", "flue.tool.call_id"].iter().any(has) {
                Some("TOOL")
            } else {
                ["flue.task.id", "flue.task.agent"]
                    .iter()
                    .any(has)
                    .then_some("AGENT")
            }
        })
        .or(match (span.scope_name.as_deref(), span.name.as_str()) {
            (Some("livekit-agents"), "agent_turn" | "start_agent_activity") => Some("AGENT"),
            (Some("livekit-agents"), "function_tool") => Some("TOOL"),
            _ => None,
        })
        .or_else(|| {
            [
                OBSERVATION_MODEL,
                "gen_ai.request.model",
                "gen_ai.response.model",
                "llm.model_name",
                "model",
            ]
            .iter()
            .any(has)
            .then_some("GENERATION")
        })
        .unwrap_or("SPAN")
        .to_string()
}

const DIRECT_TYPES: &[(&str, &str)] = &[
    ("span", "SPAN"),
    ("generation", "GENERATION"),
    ("event", "EVENT"),
    ("embedding", "EMBEDDING"),
    ("agent", "AGENT"),
    ("tool", "TOOL"),
    ("chain", "CHAIN"),
    ("retriever", "RETRIEVER"),
    ("guardrail", "GUARDRAIL"),
    ("evaluator", "EVALUATOR"),
];
const OPENINFERENCE_TYPES: &[(&str, &str)] = &[
    ("CHAIN", "CHAIN"),
    ("RETRIEVER", "RETRIEVER"),
    ("LLM", "GENERATION"),
    ("EMBEDDING", "EMBEDDING"),
    ("AGENT", "AGENT"),
    ("TOOL", "TOOL"),
    ("GUARDRAIL", "GUARDRAIL"),
    ("EVALUATOR", "EVALUATOR"),
];
const GENAI_OPERATION_TYPES: &[(&str, &str)] = &[
    ("chat", "GENERATION"),
    ("completion", "GENERATION"),
    ("text_completion", "GENERATION"),
    ("generate_content", "GENERATION"),
    ("generate", "GENERATION"),
    ("embeddings", "EMBEDDING"),
    ("invoke_agent", "AGENT"),
    ("create_agent", "AGENT"),
    ("execute_tool", "TOOL"),
];
const GENKIT_TYPES: &[(&str, &str)] = &[
    ("background-model", "GENERATION"),
    ("model", "GENERATION"),
    ("embedder", "EMBEDDING"),
    ("tool", "TOOL"),
    ("tool.v2", "TOOL"),
    ("retriever", "RETRIEVER"),
    ("evaluator", "EVALUATOR"),
];
const VERCEL_GENERATION_OPS: &[&str] = &[
    "ai.generateText.doGenerate",
    "ai.streamText.doStream",
    "ai.generateObject.doGenerate",
    "ai.streamObject.doStream",
];
const VERCEL_EMBEDDING_OPS: &[&str] = &["ai.embedMany.doEmbed", "ai.embed.doEmbed"];

fn meaningful(v: &AnyValue) -> bool {
    match v {
        AnyValue::Str(s) => !s.is_empty(),
        AnyValue::Array(items) => !items.is_empty(),
        AnyValue::KvList(kvs) => !kvs.is_empty(),
        _ => true,
    }
}

fn str_meaningful<'a>(attrs: &'a Attrs, key: &str) -> Option<&'a str> {
    match attrs.get(key) {
        Some(AnyValue::Str(s)) if !s.is_empty() => Some(s),
        _ => None,
    }
}

fn vercel_op(attrs: &Attrs, ops: &[&str]) -> bool {
    str_meaningful(attrs, "operation.name").is_some_and(|n| ops.iter().any(|op| n.starts_with(op)))
        || str_meaningful(attrs, "ai.operationId").is_some_and(|id| ops.contains(&id))
}

fn vercel_ai_type(attrs: &Attrs) -> Option<&'static str> {
    let has_model = [
        OBSERVATION_MODEL,
        "ai.model.id",
        "gen_ai.request.model",
        "gen_ai.response.model",
    ]
    .iter()
    .any(|k| attrs.get(*k).is_some_and(meaningful));
    let generation = vercel_op(attrs, VERCEL_GENERATION_OPS);
    let embedding = vercel_op(attrs, VERCEL_EMBEDDING_OPS);
    match () {
        _ if has_model && generation => Some("GENERATION"),
        _ if has_model && embedding => Some("EMBEDDING"),
        _ if !generation && !embedding && vercel_op(attrs, &["ai.toolCall"]) => Some("TOOL"),
        _ => None,
    }
}

fn model_parameters(span: &Span) -> Option<String> {
    use serde_json::Value as J;
    let a = &span.attributes;
    let scope = span.scope_name.as_deref().unwrap_or("");
    let json = |v: &AnyValue| serde_json::from_str::<J>(&v.as_column_string()).ok();
    let parse = |key: &str| a.get(key).and_then(json);
    let explicit = attr(a, OBSERVATION_MODEL_PARAMETERS)
        .and_then(json)
        .map(sanitize_params)
        .filter(js_truthy);

    let params = if scope == "ai" {
        vercel_ai_params(a, explicit)
    } else if let Some(e) = explicit {
        e
    } else if let Some(c) = (scope == "genkit-tracer")
        .then(|| {
            parse("genkit:input")
                .and_then(|v| v.get("config").cloned())
                .filter(|c| !c.is_null())
                .or_else(|| {
                    parse("genkit:output").and_then(|v| v.pointer("/request/config").cloned())
                })
        })
        .flatten()
        .filter(js_truthy)
    {
        sanitize_params(c)
    } else if let Some(p) = ["llm.invocation_parameters", "model_config"]
        .iter()
        .filter(|k| a.get(**k).is_some_and(meaningful))
        .find_map(|k| parse(k))
    {
        sanitize_params(p)
    } else {
        let mut m = serde_json::Map::new();
        for prefix in ["gen_ai.request.", "llm.invocation_parameters."] {
            // Sorted: rows must be deterministic.
            for (k, v) in sorted_prefix(a, prefix) {
                let name = &k[prefix.len()..];
                if name != "model" {
                    m.insert(name.to_string(), param_value(v.to_json()));
                }
            }
        }
        J::Object(m)
    };
    match params {
        J::Null => None,
        J::Object(m) if m.is_empty() => None,
        v => Some(v.to_string()),
    }
}

fn vercel_ai_params(a: &Attrs, explicit: Option<serde_json::Value>) -> serde_json::Value {
    use serde_json::Value as J;
    let first = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| a.get(*k))
            .map_or(J::Null, |v| J::String(js_string(v)))
    };
    let tier = serde_json::from_str::<J>(
        &a.get("ai.response.providerMetadata")
            .map(|v| v.as_column_string())
            .unwrap_or_default(),
    )
    .ok()
    .and_then(|m| m.pointer("/openai/serviceTier").cloned())
    .filter(J::is_string);
    let mut m = serde_json::Map::new();
    for (name, keys) in [
        ("maxSteps", &["ai.settings.maxSteps"][..]),
        ("toolChoice", &["ai.prompt.toolChoice"]),
        ("maxTokens", &["gen_ai.request.max_tokens"]),
        (
            "finishReason",
            &["gen_ai.response.finish_reasons", "gen_ai.finishReason"],
        ),
        ("system", &["gen_ai.system", "ai.model.provider"]),
        ("maxRetries", &["ai.settings.maxRetries"]),
        ("mode", &["ai.settings.mode"]),
        ("temperature", &["gen_ai.request.temperature"]),
    ] {
        m.insert(name.into(), first(keys));
    }
    m.insert(
        "service_tier".into(),
        tier.unwrap_or_else(|| first(&["gen_ai.request.service_tier"])),
    );
    if let Some(J::Object(e)) = explicit {
        m.extend(e);
    }
    J::Object(m)
}

fn sanitize_params(v: serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(m) => {
            serde_json::Value::Object(m.into_iter().map(|(k, v)| (k, param_value(v))).collect())
        }
        other => other,
    }
}

fn param_value(v: serde_json::Value) -> serde_json::Value {
    use serde_json::Value as J;
    match v {
        // JS has one number type: 1.0 prints as 1.
        J::Number(n) => match n.as_f64() {
            Some(f) if f.fract() == 0.0 && f.abs() < 9.0e15 && !n.is_i64() && !n.is_u64() => {
                J::Number((f as i64).into())
            }
            _ => J::Number(n),
        },
        J::String(_) => v,
        other => J::String(other.to_string()),
    }
}

fn js_truthy(v: &serde_json::Value) -> bool {
    use serde_json::Value as J;
    match v {
        J::Null => false,
        J::Bool(b) => *b,
        J::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        J::String(s) => !s.is_empty(),
        J::Array(_) | J::Object(_) => true,
    }
}

fn js_string(v: &AnyValue) -> String {
    match v {
        AnyValue::Array(items) => items.iter().map(js_string).collect::<Vec<_>>().join(","),
        AnyValue::KvList(_) => "[object Object]".into(),
        other => other.as_column_string(),
    }
}

fn usage_map(attrs: &Attrs) -> HashMap<String, i64> {
    if let Some(raw) = attr(attrs, OBSERVATION_USAGE) {
        if let Ok(serde_json::Value::Object(obj)) =
            serde_json::from_str::<serde_json::Value>(&raw.as_column_string())
        {
            return obj
                .into_iter()
                .filter_map(|(k, v)| Some((k, normalize_usage(v.as_f64()?)?)))
                .collect();
        }
    }

    // Map order is random, so aliases are ranked in the read side's `USAGE_INPUT_KEYS` order.
    let mut found = Vec::new();
    for (k, v) in attrs {
        let Some(rest) = k.strip_prefix("gen_ai.usage.") else {
            continue;
        };
        let Some(n) = usage_count(v) else {
            continue;
        };
        let (rank, name) = match rest {
            "prompt_tokens" => (1, "input"),
            "completion_tokens" => (1, "output"),
            other => match other.strip_suffix("_tokens") {
                Some(stem) => (2, stem),
                None => (0, other),
            },
        };
        found.push((rank, name, n));
    }
    found.sort_unstable();
    let mut out = HashMap::new();
    for (_, name, n) in found {
        out.entry(name.to_string()).or_insert(n);
    }
    if ["input", "output", "total"]
        .iter()
        .all(|key| out.contains_key(*key))
    {
        return out;
    }
    // A total already fixes the measurement; more buckets from another convention would
    // contradict it. This also stops a later convention after one supplies a total.
    if out.contains_key("total") {
        return out;
    }
    // Another convention only fills buckets GenAI left out, never `total`: a foreign total
    // can contradict input and output (GenAI 111 + 1201 with an OpenInference total of 848),
    // and `promote_usage` derives it from the buckets actually stored.
    let genai_filled = !out.is_empty();
    for &(key, name) in OPENINFERENCE_USAGE.iter().chain(CLAUDE_USAGE) {
        if out.contains_key("total") {
            break;
        }
        if name == "total" && genai_filled {
            continue;
        }
        if let Some(n) = attr(attrs, key).and_then(usage_count) {
            out.entry(name.to_string()).or_insert(n);
        }
    }
    out
}

fn normalize_usage(v: f64) -> Option<i64> {
    (v.is_finite() && v >= 0.0).then_some(v as i64)
}

fn numeric(v: &AnyValue) -> Option<f64> {
    match v {
        AnyValue::Int(i) => Some(*i as f64),
        AnyValue::Double(d) => d.is_finite().then_some(*d),
        AnyValue::Str(s) => s.parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

fn usage_count(v: &AnyValue) -> Option<i64> {
    match v {
        AnyValue::Double(d) => normalize_usage(*d),
        other => other.as_i64().filter(|n| *n >= 0),
    }
}

fn cost_map(attrs: &Attrs) -> HashMap<String, f64> {
    // A malformed object falls back like a missing one, as usage already does.
    if let Some(raw) = attr(attrs, OBSERVATION_COST) {
        if let Ok(serde_json::Value::Object(obj)) =
            serde_json::from_str::<serde_json::Value>(&raw.as_column_string())
        {
            return obj
                .into_iter()
                .filter_map(|(k, v)| Some((k, v.as_f64()?)))
                .collect();
        }
    }
    for &key in COST_TOTAL_KEYS {
        if let Some(total) = attr(attrs, key).and_then(numeric) {
            return HashMap::from([("total".to_string(), total)]);
        }
    }
    HashMap::new()
}

/// Adds `total` if absent, summed over every bucket.
fn promote_usage(provided: &HashMap<String, i64>) -> HashMap<String, i64> {
    let mut out = provided.clone();
    if !out.contains_key("total") {
        out.insert(
            "total".into(),
            provided.values().fold(0i64, |a, b| a.saturating_add(*b)),
        );
    }
    out
}

/// A total only from exactly input/output; a partial map misreports spend.
fn promote_cost(provided: &HashMap<String, f64>) -> Option<HashMap<String, f64>> {
    let mut out = provided.clone();
    if out.contains_key("total") {
        return Some(out);
    }
    if provided.keys().all(|k| k == "input" || k == "output") {
        let total = provided.get("input").copied().unwrap_or(0.0)
            + provided.get("output").copied().unwrap_or(0.0);
        out.insert("total".into(), total);
        return Some(out);
    }
    None
}

fn metadata_map(attrs: &Attrs) -> std::collections::BTreeMap<String, String> {
    attrs
        .iter()
        .filter_map(|(key, value)| {
            Some((
                key.strip_prefix(METADATA_PREFIX)?.to_string(),
                value.as_column_string(),
            ))
        })
        .collect()
}

fn sorted(attrs: &Attrs) -> Vec<(&String, &AnyValue)> {
    let mut v: Vec<_> = attrs.iter().collect();
    v.sort_by(|a, b| a.0.cmp(b.0));
    v
}

fn payload_string(v: serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s,
        other => other.to_string(),
    }
}

/// Borrowed string payloads skip a copy of the largest field in a span.
enum Payload<'a> {
    Str(&'a str),
    Json(serde_json::Value),
}

fn input_output(span: &Span) -> (Option<Payload<'_>>, Option<Payload<'_>>) {
    let explicit = |key| {
        attr(&span.attributes, key).map(|v| match v {
            AnyValue::Str(s) => Payload::Str(s),
            other => Payload::Json(other.to_json()),
        })
    };
    let input = explicit(OBSERVATION_INPUT);
    let output = explicit(OBSERVATION_OUTPUT);
    if input.is_some() && output.is_some() {
        return (input, output);
    }
    let (sdk_input, sdk_output) = sdk_input_output(span);
    let input = input.or(sdk_input.map(Payload::Json));
    let output = output.or(sdk_output.map(Payload::Json));
    if input.is_some() && output.is_some() {
        return (input, output);
    }
    // Only a missing side is materialized: a filled side costs no event JSON.
    let (event_input, event_output) =
        span_events_input_output(span, input.is_none(), output.is_none());
    (
        input.or(event_input.map(Payload::Json)),
        output.or(event_output.map(Payload::Json)),
    )
}

fn span_events_input_output(
    span: &Span,
    want_input: bool,
    want_output: bool,
) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
    use serde_json::Value as J;
    let mut inputs = Vec::new();
    let mut outputs = Vec::new();
    for event in &span.events {
        match event.name.as_str() {
            "gen_ai.user.message" | "gen_ai.system.message" if want_input => {
                inputs.push(span_event_json(event));
            }
            "gen_ai.assistant.message" | "gen_ai.choice" if want_output => {
                outputs.push(span_event_json(event));
            }
            _ => {}
        }
    }
    let input = (!inputs.is_empty()).then_some(J::Array(inputs));
    let output = match outputs.len() {
        0 => None,
        1 => outputs.pop(),
        _ => Some(J::Array(outputs)),
    };
    (input, output)
}

fn span_event_json(event: &crate::writer::otlp::SpanEvent) -> serde_json::Value {
    use serde_json::Value as J;
    let mut message = serde_json::Map::new();
    message.insert("event.name".into(), J::String(event.name.clone()));
    for (key, value) in sorted(&event.attributes) {
        // The event's own name is authoritative, even if an attribute uses this key.
        if key != "event.name" {
            message.insert(key.clone(), value.to_json());
        }
    }
    J::Object(message)
}

fn sdk_input_output(span: &Span) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
    use serde_json::Value as J;
    let a = &span.attributes;
    let get = |k: &str| a.get(k).map(AnyValue::to_json);
    let truthy = |v: &Option<J>| v.as_ref().is_some_and(js_truthy);
    let either = |i: Option<J>, o: Option<J>| (truthy(&i) || truthy(&o)).then_some((i, o));
    let first = |keys: &[&str]| keys.iter().find_map(|k| get(k));
    let parsed_or_raw = |v: Option<J>| v.map(|v| parse_json_payload(&v).unwrap_or(v));
    let scope = span.scope_name.as_deref().unwrap_or("");

    match scope {
        "genkit-tracer" => {
            let (i, o) = (
                parsed_or_raw(get("genkit:input")),
                parsed_or_raw(get("genkit:output")),
            );
            let unwrap =
                |v: J, key: &str| v.get(key).filter(|m| !m.is_null()).cloned().unwrap_or(v);
            return (
                i.map(|v| unwrap(v, "messages")),
                o.map(|v| unwrap(v, "message")),
            );
        }
        "ai" => {
            let mut i = first(&["ai.prompt.messages", "ai.prompt", "ai.toolCall.args"]);
            let mut o = match (get("ai.response.text"), get("ai.response.toolCalls")) {
                (Some(text), Some(calls)) => Some(J::String(
                    serde_json::json!({"role": "assistant", "content": text, "tool_calls": calls})
                        .to_string(),
                )),
                (text, _) if truthy(&text) => text,
                _ => first(&[
                    "ai.result.text",
                    "ai.toolCall.result",
                    "ai.response.object",
                    "ai.result.object",
                    "ai.response.toolCalls",
                    "ai.result.toolCalls",
                ]),
            };
            if let Some((gi, go)) = genai_input_output(a) {
                i = i.or(gi);
                o = o.or(go);
            }
            return (i, o);
        }
        "@flue/opentelemetry" => {
            let i = first(&[
                "flue.turn.input",
                "flue.tool.arguments",
                "flue.task.prompt",
                "flue.workflow.payload",
            ]);
            let o = first(&[
                "flue.turn.output",
                "flue.tool.result",
                "flue.task.result",
                "flue.operation.result",
                "flue.workflow.result",
            ]);
            if i.is_some() || o.is_some() {
                return (parsed_or_raw(i), parsed_or_raw(o));
            }
        }
        _ => {}
    }

    // Vertex ADK sets llm_request/llm_response to {} on tool calls.
    let vertex = |main: &str, tool: &str| match get(main) {
        Some(J::String(s)) if s == "{}" => get(tool),
        v if truthy(&v) => v,
        _ => get(tool),
    };
    let found = either(
        vertex(
            "gcp.vertex.agent.llm_request",
            "gcp.vertex.agent.tool_call_args",
        ),
        vertex(
            "gcp.vertex.agent.llm_response",
            "gcp.vertex.agent.tool_response",
        ),
    )
    .or_else(|| either(get("prompt"), get("all_messages_events")))
    .or_else(|| either(livekit_input(a), livekit_output(a)))
    .or_else(|| logfire_events(a))
    .or_else(|| either(get("mlflow.spanInputs"), get("mlflow.spanOutputs")))
    .or_else(|| {
        either(
            get("traceloop.entity.input"),
            get("traceloop.entity.output"),
        )
    })
    .or_else(|| either(get("input.value"), get("output.value")))
    .or_else(|| either(get("input"), get("output")))
    .or_else(|| {
        if scope != "pydantic-ai" {
            return None;
        }
        let mut i = get("pydantic_ai.all_messages");
        if let (true, Some(sys)) = (truthy(&i), get("gen_ai.system_instructions")) {
            i = i.map(|m| prepend_system_instructions(m, &sys));
        }
        either(i, get("final_result"))
    })
    .or_else(|| either(get("tool_arguments"), get("tool_response")))
    .or_else(|| key_path_pair(a, "gen_ai.prompt", "gen_ai.completion"))
    .or_else(|| key_path_pair(a, "llm.input_messages", "llm.output_messages"))
    .or_else(|| genai_input_output(a));
    found.unwrap_or((None, None))
}

fn parse_json_payload(v: &serde_json::Value) -> Option<serde_json::Value> {
    match v {
        serde_json::Value::Object(_) | serde_json::Value::Array(_) => Some(v.clone()),
        serde_json::Value::String(s) => serde_json::from_str(s).ok(),
        _ => None,
    }
}

fn livekit_input(a: &Attrs) -> Option<serde_json::Value> {
    use serde_json::Value as J;
    let get = |k: &str| a.get(k).map(AnyValue::to_json);
    let truthy = |k: &str| get(k).filter(js_truthy);
    [
        "lk.input_text",
        "lk.pii.input_text",
        "lk.user_transcript",
        "lk.pii.user_transcript",
        "lk.chat_ctx",
        "lk.pii.chat_ctx",
    ]
    .iter()
    .find_map(|k| get(k))
    .or_else(|| {
        let user = truthy("lk.user_input").or_else(|| truthy("lk.pii.user_input"));
        match truthy("lk.pii.instructions") {
            Some(sys) => {
                let mut msgs = vec![serde_json::json!({"role": "system", "content": sys})];
                msgs.extend(user.map(|u| serde_json::json!({"role": "user", "content": u})));
                Some(J::Array(msgs))
            }
            None => user,
        }
    })
    .or_else(|| get("lk.pii.function_tool.arguments"))
}

fn livekit_output(a: &Attrs) -> Option<serde_json::Value> {
    let get = |k: &str| a.get(k).map(AnyValue::to_json).filter(js_truthy);
    [
        "lk.function_tool.output",
        "lk.pii.function_tool.output",
        "lk.response.text",
        "lk.pii.response.text",
    ]
    .iter()
    .find_map(|k| get(k))
    .or_else(|| get("lk.pii.response.function_calls").filter(|c| c.as_str() != Some("[]")))
}

fn logfire_events(a: &Attrs) -> Option<(Option<serde_json::Value>, Option<serde_json::Value>)> {
    use serde_json::Value as J;
    let events = match a.get("events")?.to_json() {
        J::String(s) => match serde_json::from_str(&s) {
            Ok(J::Array(v)) => v,
            _ => Vec::new(),
        },
        J::Array(v) => v,
        _ => return None,
    };
    let is_choice = |e: &J| e.get("event.name").and_then(J::as_str) == Some("gen_ai.choice");
    let choice = events.iter().find(|e| is_choice(e)).cloned();
    let inputs: Vec<J> = events.iter().filter(|e| !is_choice(e)).cloned().collect();
    (choice.is_some() || !inputs.is_empty())
        .then(|| ((!inputs.is_empty()).then_some(J::Array(inputs)), choice))
}

fn genai_input_output(a: &Attrs) -> Option<(Option<serde_json::Value>, Option<serde_json::Value>)> {
    let get = |k: &str| a.get(k).map(AnyValue::to_json);
    let truthy = |v: &Option<serde_json::Value>| v.as_ref().is_some_and(js_truthy);
    let mut i = get("gen_ai.input.messages");
    if let (true, Some(sys)) = (truthy(&i), get("gen_ai.system_instructions")) {
        i = i.map(|m| prepend_system_instructions(m, &sys));
    }
    let o = get("gen_ai.output.messages");
    if truthy(&i) || truthy(&o) {
        return Some((i, o));
    }
    let (i, o) = (
        get("gen_ai.tool.call.arguments"),
        get("gen_ai.tool.call.result"),
    );
    (truthy(&i) || truthy(&o)).then_some((i, o))
}

fn prepend_system_instructions(
    input: serde_json::Value,
    sys: &serde_json::Value,
) -> serde_json::Value {
    use serde_json::Value as J;
    let messages = match &input {
        J::String(s) => match serde_json::from_str::<J>(s) {
            Ok(J::Array(m)) => m,
            _ => return input,
        },
        J::Array(m) => m.clone(),
        _ => return input,
    };
    if messages
        .iter()
        .any(|m| m.get("role").and_then(J::as_str) == Some("system"))
    {
        return input;
    }
    let parsed = match sys {
        J::String(s) => serde_json::from_str(s).unwrap_or_else(|_| sys.clone()),
        other => other.clone(),
    };
    let content = match &parsed {
        J::Array(parts) => parts
            .iter()
            .map(|p| match p.get("content").filter(|c| js_truthy(c)) {
                Some(c) => js_json_string(c),
                None => js_json_string(p),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        other => js_json_string(other),
    };
    let mut merged = vec![serde_json::json!({"role": "system", "content": content})];
    merged.extend(messages);
    match input {
        J::String(_) => J::String(J::Array(merged).to_string()),
        _ => J::Array(merged),
    }
}

fn js_json_string(v: &serde_json::Value) -> String {
    use serde_json::Value as J;
    match v {
        J::String(s) => s.clone(),
        J::Null => "null".into(),
        J::Array(items) => items
            .iter()
            .map(|i| {
                if i.is_null() {
                    String::new()
                } else {
                    js_json_string(i)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        J::Object(_) => "[object Object]".into(),
        other => other.to_string(),
    }
}

fn sorted_prefix<'a>(attrs: &'a Attrs, prefix: &str) -> Vec<(&'a String, &'a AnyValue)> {
    let mut fields: Vec<_> = attrs
        .iter()
        .filter(|(key, _)| key.starts_with(prefix))
        .collect();
    fields.sort_unstable_by_key(|(key, _)| *key);
    fields
}

fn key_path_pair(
    a: &Attrs,
    input: &str,
    output: &str,
) -> Option<(Option<serde_json::Value>, Option<serde_json::Value>)> {
    let (i, o) = (sorted_prefix(a, input), sorted_prefix(a, output));
    if i.is_empty() && o.is_empty() {
        return None;
    }
    Some((
        Some(key_path_object(&i, input)),
        Some(key_path_object(&o, output)),
    ))
}

const MAX_KEY_PATH_DEPTH: usize = 64;
const MAX_KEY_PATH_INDEX: usize = 10_001;

enum Node {
    Obj(Vec<(String, Node)>),
    Arr(Vec<Option<Node>>),
    Leaf(serde_json::Value),
}

fn key_path_object(attrs: &[(&String, &AnyValue)], prefix: &str) -> serde_json::Value {
    if let Some((_, v)) = attrs.iter().find(|(k, _)| k.as_str() == prefix) {
        let v = v.to_json();
        if js_truthy(&v) {
            return v;
        }
    }
    let index = |s: &str| {
        (s == "0"
            || (!s.starts_with('0') && !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())))
        .then(|| s.parse::<usize>().ok())
        .flatten()
    };
    let dotted = format!("{prefix}.");
    let paths: Vec<(Vec<&str>, serde_json::Value)> = attrs
        .iter()
        .filter_map(|(k, v)| {
            let path: Vec<&str> = k.strip_prefix(&dotted)?.split('.').collect();
            let ok = path.len() <= MAX_KEY_PATH_DEPTH
                && path.iter().all(|p| {
                    !p.is_empty()
                        && !["__proto__", "constructor", "prototype"].contains(p)
                        && (index(p).is_none() || index(p) < Some(MAX_KEY_PATH_INDEX))
                });
            ok.then(|| (path, v.to_json()))
        })
        .collect();
    let root_is_array = paths
        .iter()
        .any(|(p, _)| p.len() > 1 && index(p[0]).is_some());
    let mut root = if root_is_array {
        Node::Arr(Vec::new())
    } else {
        Node::Obj(Vec::new())
    };
    for (path, value) in paths {
        insert_path(&mut root, &path, value, &index);
    }
    node_json(root)
}

fn insert_path(
    node: &mut Node,
    path: &[&str],
    value: serde_json::Value,
    index: &dyn Fn(&str) -> Option<usize>,
) -> bool {
    let (key, rest) = (path[0], &path[1..]);
    let fresh = || match rest.first() {
        Some(next) if index(next).is_some() => Node::Arr(Vec::new()),
        _ => Node::Obj(Vec::new()),
    };
    let slot: &mut Option<Node> = match node {
        Node::Arr(items) => {
            let Some(i) = index(key) else { return false };
            if items.len() <= i {
                items.resize_with(i + 1, || None);
            }
            &mut items[i]
        }
        Node::Obj(entries) => {
            let pos = match entries.iter().position(|(k, _)| k == key) {
                Some(p) => p,
                None => {
                    if rest.is_empty() {
                        entries.push((key.to_string(), Node::Leaf(value)));
                        return true;
                    }
                    entries.push((key.to_string(), fresh()));
                    entries.len() - 1
                }
            };
            let child = &mut entries[pos].1;
            return match (rest.is_empty(), child) {
                (true, Node::Leaf(v)) => {
                    *v = value;
                    true
                }
                (false, c @ (Node::Obj(_) | Node::Arr(_))) => insert_path(c, rest, value, index),
                _ => false,
            };
        }
        Node::Leaf(_) => return false,
    };
    match (rest.is_empty(), slot) {
        (true, s @ (None | Some(Node::Leaf(_)))) => {
            *s = Some(Node::Leaf(value));
            true
        }
        (false, s @ None) => {
            *s = Some(fresh());
            insert_path(s.as_mut().unwrap(), rest, value, index)
        }
        (false, Some(c @ (Node::Obj(_) | Node::Arr(_)))) => insert_path(c, rest, value, index),
        _ => false,
    }
}

fn node_json(n: Node) -> serde_json::Value {
    use serde_json::Value as J;
    match n {
        Node::Leaf(v) => v,
        Node::Arr(items) => J::Array(
            items
                .into_iter()
                .map(|i| i.map_or(J::Null, node_json))
                .collect(),
        ),
        Node::Obj(entries) => J::Object(
            entries
                .into_iter()
                .map(|(k, v)| (k, node_json(v)))
                .collect(),
        ),
    }
}
