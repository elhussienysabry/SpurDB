<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Storage and data models

SpurDB stores every span as one row in a single trace table. By default it is an Iceberg table under the storage path, partitioned by the UTC day each span started. The query service exposes it as `traces`, and as `traces_latest` with one row per span. This page covers where the table is stored, the terminology for the traces AI agents emit, the table's columns, the query schema and the type mapping.

- [Data storage](#data-storage)
- [Terminology](#terminology)
- [Trace Table Schema](#trace-table-schema)
- [Query Schema](#query-schema)
- [Types Mapping](#types-mapping)

## Data storage

### Location

`spurdb start-server --storage-path <path>` names where tables are stored: a local directory or an object-store URL such as `s3://my-bucket/spurdb` or `gs://my-bucket/spurdb`. Under it, a table lives at `<database>/traces/<table>`, by default `default_db/traces/traces_table`. `SPURDB_DATABASE_NAME` and `SPURDB_TRACE_TABLE_NAME` rename the two. The SQL endpoint always exposes the table as `traces`.

By default the table is an Iceberg table: the namespace is the database name, the table name is `traces_table`, and its `data/` and `metadata/` folders sit in the table directory. SpurDB keeps its own files in a `.spurdb/` folder beside them; recovery markers are in `.spurdb/markers/`.

### Partitioning

Both formats partition by the **UTC calendar day of each span's `start_time`**, the span's start time supplied by the client. Iceberg applies `day(start_time)` through the partition field `start_time_day`, producing paths such as `data/start_time_day=2026-11-17/`. The Parquet format uses `date=2026-11-17/` for the same UTC date.

SpurDB converts the client's Unix nanoseconds to a timestamp in microseconds. Bare-Parquet tables store it as a naive UTC `timestamp`; Iceberg tables store it as `timestamptz`, so filters such as `start_time > now() - INTERVAL '1 hour'` compare UTC instants and prune Iceberg data files before they are read. Only the partition path renders its UTC date as `YYYY-MM-DD`. `written_at` records when SpurDB processed the write request and does not determine the partition.

For example, a span starting at `2026-02-10T23:30:00-08:00` has UTC start time `2026-02-11T07:30:00Z` and belongs to the `2026-02-11` partition, even if SpurDB receives it the next day:

- Parquet: `<storage-path>/default_db/traces/traces_table/date=2026-02-11/<file>.parquet`.
- Iceberg: `day(start_time)` produces the `start_time_day=2026-02-11` partition. By default, files are written under `<table-location>/data/start_time_day=2026-02-11/`.

### Credentials

Storage credentials come from the provider's standard SDK environment variables or workload identity, such as an IAM role on AWS. For example, on S3:

```bash
export AWS_REGION=us-west-2
spurdb start-server --storage-path s3://my-bucket/spurdb
```

### Iceberg catalog

Iceberg also needs a **catalog** to locate the table and its current metadata. SpurDB defaults to a SQL catalog backed by a local SQLite file. For a local storage path the catalog is `<storage-path>/catalog.db`. For object storage, the catalog file is `./spurdb-catalog.db` in the server's working directory; keep it on persistent storage and make it available to both the writer and query service. `SPURDB_ICEBERG_CATALOG_URI` changes the SQLite file location.

Both the writer and query service support external catalogs. Set `SPURDB_ICEBERG_CATALOG=glue` for AWS Glue, or `SPURDB_ICEBERG_CATALOG=rest` and `SPURDB_ICEBERG_CATALOG_URI` for a REST catalog. For split deployments, configure both processes with the same catalog, storage path, database and table. A table created through the local SQLite catalog is not automatically registered in Glue or another catalog. See [configurations.md](configurations.md) for the full catalog settings.

### Plain Parquet format

To write plain Parquet files instead of an Iceberg table, set `SPURDB_TABLE_FORMAT=parquet`. Use the same storage path and format for the writer and query service. The writer and the query service both support a local path, Amazon S3 and Google Cloud Storage in either format. See [storage path](configurations.md#storage-path).

With `SPURDB_TRACE_ID_BLOOM_FILTER=on`, new data files carry a Parquet bloom filter on `trace_id`, in both formats. It is off by default because the filter adds bytes and encode time to every file. Trace IDs are effectively random, so a file's `min`/`max` statistics cannot skip it for an equality lookup; the bloom filter lets a reader skip row groups that cannot contain the requested trace. The filter is written per row group and adds a small footer cost, not an extra file.

## Terminology

A **trace** captures one complete execution, such as an agent handling a user request. A **span** captures one operation within that execution, such as an LLM call, retrieval, or tool call. One trace can contain many spans:

```text
Trace: "What's the weather in Berlin and New York?"
└─ Agent execution                         ← root span
   ├─ LLM call: decide which tools to use   ← child span
   ├─ Weather tool: Berlin                  ← child span
   ├─ Weather tool: New York                ← child span
   └─ LLM call: generate final answer       ← child span
```

This is one trace containing five spans. Each span has its own start and end times and can carry inputs, outputs, status, model information, token usage, and other attributes. Spans can overlap when an agent runs operations in parallel. An LLM call containing many conversation messages is still one span: spans represent operations, not individual messages.

An **observation** is the dashboard's term for an individual span. The **Traces** page groups spans into complete executions; the **Observations** page lists individual spans across traces. Observations are not a separate level in the data model.

A span can be both a child and a parent. In this second trace, the context retrieval span is a child of the agent span and the parent of two operations:

```text
Trace: "Summarize this support ticket"
└─ Agent execution                         ← root span
   ├─ Retrieve context                     ← child span; parent of the next two spans
   │  ├─ Search related tickets            ← child span of Retrieve context
   │  └─ Fetch ticket details              ← child span of Retrieve context
   └─ LLM call: summarize                  ← child span of Agent execution
```

Each span has a `type` describing the operation it records:

| Type | Operation |
|---|---|
| `SPAN` | A generic operation; the default when no more specific type is identified |
| `AGENT` | An agent execution |
| `GENERATION` | An LLM call |
| `TOOL` | A tool call |
| `CHAIN` | A sequence or workflow of operations |
| `RETRIEVER` | A retrieval operation |
| `EMBEDDING` | An embedding operation |
| `GUARDRAIL` | An input or output check against constraints |
| `EVALUATOR` | An evaluation of an output or behavior |
| `EVENT` | A recorded event |

## Trace Table Schema

In SpurDB, **each row in the `traces` table represents a span**. The combination of `trace_id` and `span_id` identifies a span.

SpurDB maintains schema versions for the trace table. The current build supports only `V1`, selected by `SPURDB_TRACE_TABLE_SCHEMA_VERSION` (default: `V1`). V1 has a flat set of 43 top-level columns; their names, types and descriptions appear below in the writer's physical order for Parquet and newly created Iceberg tables. All columns are nullable.

| Column | Subfield | Type | Description |
|---|---|---|---|
| `trace_id` | — | string | A nonzero 16-byte ID. OTLP/protobuf bytes become lowercase hexadecimal; OTLP/JSON IDs must be valid hexadecimal and are lowercased |
| `span_id` | — | string | A nonzero 8-byte OTLP span ID, normalized like `trace_id` |
| `parent_span_id` | — | string | OTLP parent span ID, normalized like `trace_id`; parentless spans get `t-<trace_id>`. The server does not emit a separate row for that synthetic parent |
| `start_time` | — | timestamp | Client span start time in Unix nanoseconds, converted to UTC microseconds; determines the daily partition. Omitted or null OTLP/JSON times default to 0 (Unix epoch); malformed or out-of-range supplied times reject the request |
| `end_time` | — | timestamp | Span end, set only when the supplied end time is positive |
| `written_at` | — | timestamp | When SpurDB processed the write request, not when its storage commit completed. One value per request. The version column for dedup |
| `event_bytes` | — | int64 | Decompressed request-body bytes divided by the decoded span count, rounded down; an approximate share per span |
| `completion_start_time` | — | timestamp | Client-reported first-output-token time from `trace.observation.completion_start_time`: numeric nanoseconds (integer strings accepted) or an RFC 3339 string |
| `cost_details` | — | json | `provided_cost_details` with its supplied `total`, or `input + output` when all keys are `input`/`output` (a missing side counts as zero). Otherwise this column is unset |
| `environment` | — | string | Checks `trace.environment`, `deployment.environment.name`, then `deployment.environment`; for each key, checks span then resource attributes. Defaults to `default` |
| `is_app_root` | — | bool | `true` when the span had no parent |
| `observation_level` | — | string | `trace.observation.level`, upper-cased; else `ERROR` when the OTLP status code is error; else `DEFAULT` |
| `model_parameters` | — | string | JSON text from explicit parameters or SDK mappings, including Genkit config, `llm.invocation_parameters`, `model_config`, and `gen_ai.request.*`. Object values that are neither numbers nor strings are JSON-encoded as strings; Vercel merges explicit fields over SDK defaults |
| `name` | — | string | OTLP span name |
| `prompt_name` | — | string | `trace.observation.prompt.name`, else `trace.prompt.name` |
| `prompt_version` | — | int64 | `trace.observation.prompt.version`, else `trace.prompt.version` |
| `provided_cost_details` | — | json | Numeric fields from the `trace.observation.cost_details` JSON object; non-numeric values are dropped and negative numbers are retained. Without a valid object (missing or malformed), `llm.cost.total`, else `operation.cost`, becomes `total` |
| `provided_model_name` | — | string | `trace.observation.model.name`, `gen_ai.response.model`, `ai.model.id`, `gen_ai.request.model`, `llm.response.model`, `llm.model_name` or `model` |
| `provided_usage_details` | — | json | Non-negative numeric fields from the `trace.observation.usage_details` JSON object, retaining its keys and truncating to int64; otherwise normalized `gen_ai.usage.<k>` attributes: `prompt_tokens` becomes `input`, `completion_tokens` becomes `output`, and any other `<k>_tokens` becomes `<k>`. When several attributes normalize to one key, the first valid value of `<k>`, then `prompt_tokens` or `completion_tokens`, then `<k>_tokens` is stored. Missing `input` and `output` are then filled from OpenInference `llm.token_count.prompt`/`completion`, then Claude Code `input_tokens`/`output_tokens`. Another convention's `total` is used only when no `gen_ai.usage.*` bucket exists, because a total from a different convention can contradict the stored buckets; otherwise the total is their sum. Once a `total` is present from any convention, no other convention adds buckets. A valid explicit object suppresses fallback, even when empty, and a malformed one falls back like a missing object |
| `release` | — | string | `trace.release` |
| `scope_name` | — | string | OTLP instrumentation scope name |
| `scope_version` | — | string | OTLP instrumentation scope version |
| `service_name` | — | string | *resource* `service.name` |
| `service_version` | — | string | *resource* `service.version` |
| `session_id` | — | string | `session.id`, else `trace.session.id`, else `gen_ai.conversation.id` |
| `status_message` | — | string | `trace.observation.status_message`, else the OTLP status message |
| `tags` | — | list&lt;string&gt; | `trace.tags` array; elements are converted to strings and retain their original order |
| `telemetry_sdk_language` | — | string | *resource* `telemetry.sdk.language` |
| `telemetry_sdk_name` | — | string | *resource* `telemetry.sdk.name` |
| `telemetry_sdk_version` | — | string | *resource* `telemetry.sdk.version` |
| `trace_name` | — | string | `trace.name` |
| `type` | — | string | Span category from a recognized `trace.observation.type` value (case-insensitive), then supported SDK inference, then specific model attributes; otherwise `SPAN`. An unsupported explicit type falls through to inference. |
| `usage_details` | — | json | `provided_usage_details` plus `total` when absent, summed across all buckets with int64 saturation |
| `user_id` | — | string | `user.id`, else `trace.user.id` |
| `version` | — | string | `trace.version`, else *resource* `service.version` |
| `input` | — | string | Explicit `trace.observation.input`, SDK-specific prompt mapping, then `gen_ai.user.message` / `gen_ai.system.message` span events; strings are stored verbatim, other values as JSON text (OTLP bytes become hex text). An explicit input overrides SDK input independently of output. |
| `output` | — | string | Explicit `trace.observation.output`, SDK-specific completion mapping, then `gen_ai.assistant.message` / `gen_ai.choice` span events; encoded like `input` |
| `metadata` | — | Map&lt;String, String&gt; | `trace.observation.metadata.<path>` attributes keyed by path (`user.plan`); scalar values become text, structured values become JSON text, and bytes become hex. Keys are sorted; absent metadata is null |
| `attributes` | — | Map&lt;String, String&gt; | Custom and standard span attributes outside the flattened payload, scalar alias, and explicit metadata mappings (for example, `http.response.status_code`, `gen_ai.tool.call.id`, `error.type`). Encoded like `metadata`. Null when no such attributes remain |
| `resource_attributes` | — | Map&lt;String, String&gt; | Every *resource* attribute (`host.name`, `cloud.region`, `service.namespace`, …), encoded like `metadata` |
| `scope_attributes` | — | Map&lt;String, String&gt; | Every instrumentation-scope attribute, encoded like `metadata` |
| `events` | — | string | Span events as a JSON array in wire order: `{"time", "name", "attributes"}`, plus `dropped_attributes_count` when nonzero. `time` is RFC 3339 UTC with nanoseconds; attribute values keep their JSON types and keys are sorted. `exception` events keep `exception.type`, `exception.message` and `exception.stacktrace`. Null when the span has no events |
| `provider_name` | — | string | `gen_ai.provider.name`, else `gen_ai.system`, else `ai.model.provider` |

### Trace Table Attributes

The wire request uses OpenTelemetry's trace schema; this table is SpurDB's storage schema. Resource and instrumentation-scope attributes retain their own maps, and every span event is stored in `events`. Explicit `trace.observation.metadata.*` span keys go into `metadata` with the prefix removed. For new writes, `attributes` excludes all recognized payload keys, including a secondary input/output key when an explicit value wins. Direct aliases for environment, user, session, model, provider and prompt columns are likewise excluded even when a higher-priority alias wins. Keys used only to classify a span, such as `gen_ai.tool.call.id`, remain available. Older rows retain their original maps. Links, span kind, `traceState`, flags, the OTLP status code (other than `ERROR` in `observation_level`), dropped counts and schema URLs are not stored.

JSON `bytesValue` attributes are decoded from base64 into bytes, matching protobuf. Both encodings store byte-valued input/output as hexadecimal text. Nested byte attributes are decoded the same way. Malformed known fields or invalid trace/span IDs reject the entire request before any rows are written.

SpurDB maps SDK attributes such as `gen_ai.input.messages` and `gen_ai.output.messages` into the trace table's `input` and `output` columns. Each explicit `trace.observation.input` or `trace.observation.output` takes precedence for its own column. For example, explicit input and an SDK output populate both columns. When both an explicit and a secondary input are sent, only the explicit input is stored; the secondary input is omitted from `attributes` even if its value differs. When no attribute fills a side, OTLP span events fill it: `gen_ai.user.message` and `gen_ai.system.message` become `input`, and `gen_ai.assistant.message` and `gen_ai.choice` become `output`, each as a JSON object with `event.name` and its attributes. `input` is always an array, in event order; a single output event is stored as an object and several are stored as an array.

### Deduplication

`trace_id` and `span_id` together identify a span. Within each flush, `written_at` breaks ties between versions of that key: the row with the greatest value wins. Equal values keep the first row seen. Retries in later flushes remain separate stored rows; query `traces_latest` for one row per span (see [Query Schema](#query-schema)).

## Query Schema

Two relations are queryable:

- `traces`: every stored row. A span written more than once (an exporter retry, or the same export sent again) appears once per write.
- `traces_latest`: one row per span, the one with the newest `written_at`. The dashboard reads this relation. Spans are grouped by `trace_id`, `span_id` and `start_time`, so time filters still prune partitions; writes of one span with different start times count as different spans.

The query service exposes the 43 stored V1 columns plus these four nullable `double` (`Float64` / SQL `DOUBLE`) columns. They are computed on read, not stored in Parquet or Iceberg.

| Column | Type | Description |
|---|---|---|
| `usage_input` | double | First numeric `input`, `prompt_tokens` or `input_tokens` in `provided_usage_details` |
| `usage_output` | double | First numeric `output`, `completion_tokens` or `output_tokens` in `provided_usage_details` |
| `usage_total` | double | Numeric `total` in `provided_usage_details`, otherwise the sum of its numeric fields |
| `cost_total` | double | Numeric `total` in `provided_cost_details`, otherwise the sum of its numeric fields; no model-price lookup |

Missing, empty, non-object or malformed JSON gives null totals.

Map columns are read with subscripts, for example `attributes['http.response.status_code']`, which return the value or null. `map_keys`, `map_values` and `cardinality` are also available; `element_at` and `map_extract` return the value wrapped in a one-element list. `events` and the `*_details` columns are JSON text, read with `json_extract`, `json_extract_string` and `json_array_length`.

Queries are a single `SELECT`, or a plain `EXPLAIN` of one, over `traces` and `traces_latest`. A query may call only these functions; any other is rejected with `function not allowed`:

| Kind | Functions |
|---|---|
| Aggregate | `count`, `sum`, `avg`, `min`, `max`, `percentile_cont` |
| Window | `row_number`, `rank`, `dense_rank`, `lag`, `lead`, `first_value`, `last_value` |
| Conditional | `coalesce`, `nullif`, `greatest`, `least` |
| String | `lower`, `upper`, `length`, `char_length`, `substring`, `trim`, `ltrim`, `rtrim`, `replace`, `concat` |
| Numeric | `abs`, `round`, `floor`, `ceil`, `ceiling` |
| Time | `date_trunc`, `now`, `current_date`, `current_timestamp`, `to_timestamp`, `epoch_ms` |
| Map | `element_at`, `map_extract`, `map_keys`, `map_values`, `cardinality` |
| JSON | `json_extract`, `json_extract_string`, `json_array_length` |

**NOTE:** The dashboard may estimate missing costs from model prices and token usage. Those estimates and the query-only columns are not written back into V1 data files.

## Types Mapping

SpurDB uses Arrow types in memory and Parquet types in storage; the table below maps each trace field type to its Arrow/Parquet and Iceberg representation.

| Type here | Arrow / Parquet | Iceberg |
|---|---|---|
| string | `Utf8` | `string` |
| int64 | `Int64` | `long` |
| bool | `Boolean` | `boolean` |
| timestamp | Parquet: `Timestamp(Microsecond, None)`; Iceberg: `Timestamp(Microsecond, Some("+00:00"))` | Parquet: `timestamp`; Iceberg: `timestamptz` |
| list&lt;string&gt; | `List<Utf8>` | `list<string>` |
| Map&lt;String, String&gt; | `Map<Utf8, Utf8>` | `map<string, string>` |
| json | `Utf8` holding a JSON object (`{"input":12,"total":12}`) | `string` |

Timestamps are truncated from the span's nanoseconds to microseconds.
