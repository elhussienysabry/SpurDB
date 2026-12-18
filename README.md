<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/onehouseinc/SpurDB/main/docs/brand/spurdb-wordmark-dark.svg">
  <img alt="SpurDB" src="https://raw.githubusercontent.com/onehouseinc/SpurDB/main/docs/brand/spurdb-wordmark-light.svg" width="400">
</picture>

# SpurDB: An open-source database on object storage for AI agents

[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE.txt)

SpurDB stores AI agent traces as open tables on object storage. Agents send traces with any OpenTelemetry exporter. SpurDB writes them as Apache Parquet files in Apache Iceberg tables on your cloud storage buckets and serves them through DuckDB SQL and a web UI. One four-vCPU writer handles about 1 GB/s of traces, and Spark, Ray or an Iceberg engine/pipeline can read the same tables.

[Quickstart](#quickstart) · [Why SpurDB](#why-spurdb) · [Connect your agents](#connect-your-own-agents) · [Query with SQL](#query-with-sql) · [Benchmarks](#benchmarks) · [Docs](#docs)

## What is SpurDB

SpurDB is an open-source database for the data AI agents produce and consume. It stores agent traces: the LLM calls, retrievals, embeddings, agent actions and tool calls an agent makes while it handles a request. It ships as one binary, `spurdb`, which runs three services:

- The **writer** accepts OpenTelemetry traces over OTLP/HTTP and OTLP/gRPC. It validates and transforms incoming spans, preserving inputs and outputs, model and tool calls, token usage, cost, and metadata supplied by supported instrumentation. It batches spans into Parquet files and commits them to an Iceberg table on local disk or in an object-storage bucket. It can be configured to write standalone Parquet files when the Iceberg format is not wanted.
- The **query service** answers SQL over an Arrow Flight SQL endpoint, for ADBC and JDBC clients. Query backends are pluggable, and embedded DuckDB 2.0 is the one supported today. The service caches Parquet data in memory and on local disk by default and does not cache query results. For Iceberg, it caches snapshot scan metadata and refreshes the catalog in the background every second by default.
- The **UI** is a trace explorer in the browser. It lists traces and individual spans, shows their inputs and outputs, and shows token usage and cost when available.

Other engines and tools read the same tables directly from storage. The components SpurDB implements are orange in this diagram:

![SpurDB architecture: the writer stores OpenTelemetry traces as Iceberg tables on object storage, and query service instances, other engines and training tools read the same tables](https://raw.githubusercontent.com/onehouseinc/SpurDB/main/docs/images/architecture.svg)

## Why SpurDB

Improving an agent is data science on its traces. Engineers read traces to debug a failed run, replay production traces to evaluate a change to a prompt, a model or a workflow, and curate them into datasets for post-training. Observability tools serve the first of these: they show recent runs and commonly bound storage with short retention windows. Evals and post-training read months of history in bulk, from engines such as Spark and from training pipelines, so traces have to be kept long term in a form those tools can read.

| Problem                                                                                                                          | How SpurDB solves it                                                                                                                                                                                                                                                                                                                                                               |
| -------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A trace store that keeps data on its query nodes has to expire history with TTLs to make it fit.                                 | Traces are Parquet files in an Iceberg table on object storage such as Amazon S3. Storage is low-cost and scales with trace volume, so you can retain large execution histories without relying on aggressive TTLs.                                                                                                                                                                |
| Debugging, evals and training each read traces with a different tool, so teams keep one export per use and the copies can drift. | The query service answers SQL for ADBC and JDBC clients. Apache Spark, Apache Flink, Trino and Presto, as well as Databricks, Snowflake and BigQuery through their supported format integrations, read the same tables directly, given compatible catalog and storage access.                                                                                                      |
| Spans carry full prompts, outputs and tool results, so trace volume is large.                                                    | One four-vCPU writer averaged 1.078 GB/s and 343,145 spans/sec writing Iceberg to S3 in the [writer benchmarks](https://github.com/onehouseinc/SpurDB/blob/main/docs/benchmarks.md#trace-writer-benchmarks), measured as uncompressed OTLP/protobuf bytes of acknowledged writes. The writer scales with the number of cores.                                                                                                      |
| Acknowledging a write before it is durable risks losing it, and a separate write-ahead log writes every byte twice.              | By default the writer acknowledges a request after its data files and recovery markers are written to storage. Object storage is the write-ahead log, and the Iceberg snapshot commit that follows references the same files in place.                                                                                                                                             |
| Bulk reads for evals and training compete with writes when both run on the same nodes.                                           | The writer and the query service can run on separate nodes that share only storage and the catalog, so you add query replicas, or use Spark and Trino, without touching the writer. In the [query benchmarks](https://github.com/onehouseinc/SpurDB/blob/main/docs/benchmarks.md#trace-query-benchmarks), a four-vCPU query node returned one trace from a 250 GB table in a warm median of 565 ms.                                |
| Instrumentation written against one store's SDK has to be redone to move to another store.                                       | Any OpenTelemetry exporter that sends OTLP/HTTP, as protobuf or JSON, or OTLP/gRPC can write to SpurDB. The writer fills model, token usage, user and session columns from the OpenTelemetry semantic conventions and the attributes of other supported SDKs, and it keeps the remaining span attributes in a map you can query.                                                                                            |
| Trying a store on a laptop and running it in production often need two different setups.                                         | On a laptop, `spurdb start-server` runs the writer, the query service and the UI in one process, with tables on local disk and without Docker. For production, the repository's `Dockerfile` builds an image of the same binary that you [deploy on a Linux server](#deploy-with-docker) or on Kubernetes, with the writer and the query service together or as separate services. |

We built SpurDB after hitting these problems with our own agents at Onehouse. We maintained three copies of the traces, for debugging, evals and training data, each with its own access path and cleanup job, and the copies drifted. SpurDB keeps one copy, in open table formats on object storage, where a SQL client, a Spark job and a training pipeline can all read it. [Benchmarks](#benchmarks) has the full numbers, and [current limits](#current-limits) lists what this release does not do.

## Quickstart

**1. Install** on macOS or Linux with pip, in a virtual environment. The install needs pip 20.3 or newer: check with `pip --version` after activating the environment, and upgrade an older pip with `pip install --upgrade pip`. The last three packages are the Python SQL client used in step 4:

```bash
python3 -m venv spurdb-env && . spurdb-env/bin/activate
pip install spurdb adbc-driver-flightsql pyarrow pandas
```

With [cargo-binstall](https://github.com/cargo-bins/cargo-binstall) installed, download the prebuilt SpurDB binary with one command (see [Build from source](#build-from-source) to compile it yourself):

```bash
cargo binstall spurdb
```

**2. Start the server** in the background. It accepts OpenTelemetry traces on port `4318`, serves SQL on port `8815` and the UI on port `8080`, and stores traces as an Iceberg table under `./spurdb-data`. The `sleep` gives it a few seconds to start listening before the next step:

```bash
spurdb start-server --storage-path ./spurdb-data > spurdb.log 2>&1 &
sleep 5
```

**3. Load 100 sample agent traces.** The traces are queryable about three seconds after the command exits, so the `sleep` waits for them before the next step:

```bash
spurdb load-sample-traces
sleep 5
```

**4. Query them with SQL.** The pip command in step 1 already installed the Python client. If you installed SpurDB with Cargo, set up the client before running this example:

```bash
python3 -m venv spurdb-env && . spurdb-env/bin/activate
python -m pip install adbc-driver-flightsql pyarrow pandas
```

Run the query with the environment active:

```bash
python -W ignore -c "
import adbc_driver_flightsql.dbapi as f
with f.connect('grpc://127.0.0.1:8815') as c, c.cursor() as k:
    k.execute('''SELECT user_id, count(DISTINCT trace_id) AS traces, count(*) AS spans,
       count(DISTINCT CASE WHEN observation_level = 'ERROR' THEN trace_id END) AS failed_traces
FROM traces_latest GROUP BY user_id ORDER BY user_id''')
    print(k.fetch_arrow_table().to_pandas().to_string(index=False))"
```

```text
user_id  traces  spans  failed_traces
  alice      23    253              0
    bob      16    168              8
  carol      16    176              0
   dave       8     88              0
   erin      16    176              0
  frank       7     77              0
  grace      14     56              0
```

Then open <http://127.0.0.1:8080> to browse the same traces in the UI. This is one of `bob`'s failed refunds, with the failing tool call selected:

![SpurDB UI showing the refund trace's span tree, with the failing tool span's input, output, span attributes and exception event](https://raw.githubusercontent.com/onehouseinc/SpurDB/main/docs/images/dashboard-trace.png)

Stop the server with `kill %1`, which ends this terminal's background job. The traces stay in `./spurdb-data` for the next start. From here, [connect your own agents](#connect-your-own-agents) or try [more queries](#query-with-sql).

## Guide

- [Start the server](#start-the-server)
- [Load sample traces](#load-sample-traces)
- [Connect your own agents](#connect-your-own-agents)
- [Query with SQL](#query-with-sql)
- [Browse traces in the SpurDB UI](#browse-traces-in-the-spurdb-ui)

### Start the server

One `spurdb start-server` process runs every service. `--storage-path` is required and tells SpurDB where to store its tables: a local directory, or an object-store URL such as `s3://my-bucket/spurdb`.

```bash
spurdb start-server --storage-path ./spurdb-data
```

| Listener | Purpose | Setting | Default |
|---|---|---|---|
| Writer | Accepts OTLP/HTTP traces at `POST /v1/traces` | `SPURDB_WRITER_HOST` | `0.0.0.0:4318` |
| Writer (gRPC) | Accepts OTLP/gRPC traces over `TraceService/Export` | `SPURDB_GRPC_ADDR` | `0.0.0.0:4317` |
| Query service | Serves SQL over Arrow Flight SQL | `SPURDB_QUERY_HOST` | `0.0.0.0:8815` |
| UI | Trace explorer in the browser | `SPURDB_DASHBOARD_HOST` | `0.0.0.0:8080` |
| Query service operations | `/metrics` and `/health` | `SPURDB_QUERY_METRICS_HOST` | `0.0.0.0:9464` |
| UI operations | `/metrics` and `/health` | `SPURDB_DASHBOARD_METRICS_ADDR` | `0.0.0.0:9465` |

Configuration names call the UI `dashboard`. None of these listeners has authentication: anyone who can reach SpurDB's ports can write and read traces. On a server with a public address, keep the ports closed in its firewall or security group and reach them through [SSH forwarding](#browse-traces-in-the-spurdb-ui).

**Running it.** The command above runs in the foreground and logs `spurdb listening` and `read and dashboard listening` once the server is ready. Leave that terminal running and use a second terminal for the other commands. If you installed with pip, run `. spurdb-env/bin/activate` in the second terminal first, because `spurdb` is installed inside that environment. The Quickstart starts the server in the background instead, so one terminal is enough.

**Where the data goes.** Traces are stored as an Iceberg table in `./spurdb-data/default_db/traces/traces_table`, with its SQLite catalog at `./spurdb-data/catalog.db`. The query service also creates `./spurdb-read-cache` in the current directory, which is safe to delete while the server is stopped. Restart with the same `--storage-path` to keep your data.

**Object storage.** Pass a bucket URL as the storage path. Storage credentials come from the provider's standard SDK environment variables or workload identity, such as an IAM role on AWS. With an object-store path, the default SQLite catalog file is `./spurdb-catalog.db` in the server's working directory; keep it on persistent storage, or use an AWS Glue or REST catalog. See [data storage](https://github.com/onehouseinc/SpurDB/blob/main/docs/storage-and-data-models.md#data-storage) for catalogs, partitioning and the plain Parquet format.

```bash
export AWS_REGION=us-west-2
spurdb start-server --storage-path s3://my-bucket/spurdb
```

**Separate writer and query service.** `--services writer` runs writes only, and `--services query_service` runs the query service with the UI. Both processes need the same storage path and catalog. See [server modes](https://github.com/onehouseinc/SpurDB/blob/main/docs/configurations.md#server-modes).

**Ports already in use.** If a port is taken, for example by an OpenTelemetry Collector on `4317` or `4318`, the server exits with `Address already in use`. Stop the other process, or move SpurDB's listeners by prefixing the start command with new addresses from the table above. Then use the new ports in the other commands: `--url` for `load-sample-traces`, the `grpc://` address in the SQL examples, and the UI address in the browser. For example, to move the writer:

```bash
SPURDB_WRITER_HOST=0.0.0.0:4319 SPURDB_GRPC_ADDR=0.0.0.0:4320 \
  spurdb start-server --storage-path ./spurdb-data
```

Set `SPURDB_GRPC_ADDR=off` to serve HTTP only.

### Load sample traces

`spurdb load-sample-traces` sends 100 synthetic agent traces (994 spans) to a running server at `http://127.0.0.1:4318`, and exits. The traces are queryable about three seconds later.

```bash
spurdb load-sample-traces
```

The traces come from two services, `acme-support-agent` and `acme-docs-assistant`, serving seven users (`alice` to `grace`). `bob`'s refund requests fail with a tool timeout, which gives you errors to look for. Their timestamps fall inside the UI's default 24-hour range.

Run the command once: a second run stores every span twice. `--seed 2` adds a distinct set instead, `--num-traces` changes the amount (1 to 10000), and `--url` targets another writer. To load your own OTLP/JSON files, use `scripts/local-dashboard/upload.sh` from the [local development stack](https://github.com/onehouseinc/SpurDB/blob/main/CONTRIBUTING.md#local-development-stack).

### Connect your own agents

SpurDB stores standard OpenTelemetry traces, so an agent needs no SpurDB-specific code to send them: point its OpenTelemetry exporter at the writer.

**Example: Claude Code.** Claude Code can export a trace for each turn, with a span for every model request and tool call, including the model and token usage. It redacts prompt text and tool inputs by default; add `OTEL_LOG_USER_PROMPTS=1` and `OTEL_LOG_TOOL_DETAILS=1` to store them. It reads these settings at startup, so set them before launching it, or in the `env` block of `~/.claude/settings.json` to trace every session; see Claude Code's [monitoring docs](https://code.claude.com/docs/en/monitoring-usage). Start it with tracing sent to SpurDB:

```bash
CLAUDE_CODE_ENABLE_TELEMETRY=1 CLAUDE_CODE_ENHANCED_TELEMETRY_BETA=1 \
  OTEL_TRACES_EXPORTER=otlp OTEL_METRICS_EXPORTER=none OTEL_LOGS_EXPORTER=none \
  OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf \
  OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:4318/v1/traces \
  claude
```

Its traces appear under the service `claude-code`. A turn that runs one tool looks like this:

```text
claude_code.interaction
├── claude_code.llm_request           model, input/output/cache tokens
├── claude_code.tool
│   ├── claude_code.tool.blocked_on_user
│   └── claude_code.tool.execution
└── claude_code.llm_request
```

See [Claude Code telemetry](docs/claude-code.md) for the user-settings form, the
columns and attributes SpurDB stores, verification queries, privacy gates and
troubleshooting. The repository also includes a setup skill: run
`/spurdb-claude-code` in a Claude Code session started in this repository.

**Any agent.** Agent frameworks that emit OpenTelemetry read the standard exporter variables. The SDK appends `/v1/traces` to `OTEL_EXPORTER_OTLP_ENDPOINT`; set `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` instead to give the full URL. SpurDB stores traces only and answers metrics and logs exports with `501`, so turn those exporters off if the agent sends them. Set the variables in the agent's environment:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_METRICS_EXPORTER=none OTEL_LOGS_EXPORTER=none
```

**An agent with no instrumentation yet.** Add spans with the OpenTelemetry SDK. This Python script sends one agent span with one LLM call inside it. Install `opentelemetry-sdk` and `opentelemetry-exporter-otlp-proto-http` with pip, set the variables above, and run it:

```python
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

provider = TracerProvider(resource=Resource.create({"service.name": "my-agent"}))
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
tracer = provider.get_tracer("my-agent")

with tracer.start_as_current_span("invoke_agent my-agent") as agent:
    agent.set_attributes({"gen_ai.operation.name": "invoke_agent",
                          "user.id": "alice", "session.id": "conv-1"})
    with tracer.start_as_current_span("chat gpt-4o") as llm:
        llm.set_attributes({"gen_ai.operation.name": "chat",
                            "gen_ai.request.model": "gpt-4o",
                            "gen_ai.usage.input_tokens": 120,
                            "gen_ai.usage.output_tokens": 45})

provider.shutdown()
```

**What SpurDB reads from a span.** SpurDB stores the script's two spans under the service `my-agent` with the types `AGENT` and `GENERATION`, and the LLM span carries the model `gpt-4o` with 120 input and 45 output tokens. The writer fills the model, token usage, input, output, user and session columns from the OpenTelemetry semantic conventions (`gen_ai.*`, `user.id`, `session.id`). It also recognizes attributes emitted by the Vercel AI SDK, OpenInference, OpenLLMetry, Genkit, Google ADK, LiveKit, MLflow and Pydantic AI. `user_id` and `session_id` are read from each span, so set them on every span you want to filter by user or session. Span attributes that are not mapped to a column stay queryable in the `attributes` map, and resource and scope attributes keep their own maps. The [trace table schema](https://github.com/onehouseinc/SpurDB/blob/main/docs/storage-and-data-models.md#trace-table-schema) lists each column and the attributes it reads.

**Protocols.** SpurDB accepts these OTLP protocols, and it accepts requests compressed with gzip (`OTEL_EXPORTER_OTLP_COMPRESSION=gzip`) on HTTP and gRPC:

| `OTEL_EXPORTER_OTLP_PROTOCOL` | Supported | Notes |
|---|---|---|
| `http/protobuf` | Yes, recommended | Sent as `application/x-protobuf`. Smaller requests that are cheaper to decode than JSON. It is the OTLP default and what the [benchmarks](https://github.com/onehouseinc/SpurDB/blob/main/docs/benchmarks.md) use. |
| `http/json` | Yes | Sent as `application/json`. Easier to read when debugging or writing requests by hand. |
| `grpc` | Yes | `TraceService/Export` on `:4317`, unencrypted. Point `OTEL_EXPORTER_OTLP_ENDPOINT` at `http://127.0.0.1:4317` and leave off the HTTP signal path. A `SPURDB_GRPC_ADDR=off` server accepts HTTP only. |

### Query with SQL

Query with any ADBC or Arrow Flight SQL client; no username or password is needed. The examples below use a small shell function, `spurdb_sql`, which runs one query through the Python ADBC driver and prints the result as a table. Its `-W ignore` hides the ADBC driver's DB-API autocommit warning, which does not affect read-only queries. Paste the function into your terminal before running the examples, with the Quickstart's Python environment active. Without that environment, replace `python` in the function with `uv run --no-project --with adbc-driver-flightsql --with pyarrow --with pandas python`; [uv](https://docs.astral.sh/uv/) then fetches the driver on first use. The results shown are for the sample traces alone.

```bash
spurdb_sql() {
  python -W ignore -c "
import sys, adbc_driver_flightsql.dbapi as f
with f.connect('grpc://127.0.0.1:8815') as c, c.cursor() as k:
    k.execute(sys.argv[1])
    print(k.fetch_arrow_table().to_pandas().to_string(index=False))" "$1"
}
```

**One row per user**, with their conversations, traces, spans and failed traces:

```bash
spurdb_sql "SELECT user_id, count(DISTINCT session_id) AS sessions,
       count(DISTINCT trace_id) AS traces, count(*) AS spans,
       count(DISTINCT CASE WHEN observation_level = 'ERROR' THEN trace_id END) AS failed_traces
FROM traces_latest GROUP BY user_id ORDER BY user_id"
```

```text
user_id  sessions  traces  spans  failed_traces
  alice        15      23    253              0
    bob         8      16    168              8
  carol         8      16    176              0
   dave         8       8     88              0
   erin         8      16    176              0
  frank         7       7     77              0
  grace         7      14     56              0
```

**Token usage by provider and model:**

```bash
spurdb_sql "SELECT provider_name, provided_model_name AS model, count(*) AS calls,
       CAST(sum(usage_input) AS BIGINT) AS input_tokens,
       CAST(coalesce(sum(usage_output), 0) AS BIGINT) AS output_tokens
FROM traces_latest WHERE provided_model_name IS NOT NULL
GROUP BY ALL ORDER BY input_tokens DESC"
```

```text
provider_name                  model  calls  input_tokens  output_tokens
    anthropic      claude-sonnet-4-6     76        139920           9044
       openai                 gpt-4o     48        109280           6048
    anthropic       claude-haiku-4-5     32         86880           3960
       openai           gpt-4.1-mini     30         45640           3145
       openai text-embedding-3-small    100          2116              0
```

**What failed in `bob`'s first conversation, from the standard error attributes and exception events:**

```bash
spurdb_sql "SELECT trace_id, name, attributes['error.type'] AS error_type,
       coalesce(attributes['http.response.status_code'], '-') AS http_status,
       json_extract_string(events, '\$[0].attributes.\"exception.message\"') AS message
FROM traces_latest WHERE session_id = 'conv-bob-1'
  AND observation_level = 'ERROR' ORDER BY start_time"
```

```text
                        trace_id                       name   error_type http_status                          message
a37f0b90c585a1bc156c69af6fbad265 invoke_agent support-agent TimeoutError           - payment service timeout after 8s
a37f0b90c585a1bc156c69af6fbad265  execute_tool issue_refund TimeoutError           - payment service timeout after 8s
a37f0b90c585a1bc156c69af6fbad265      POST /v1/issue_refund TimeoutError         504               upstream timed out
```

**Where a span ran**, from its resource and scope attributes:

```bash
spurdb_sql "SELECT DISTINCT service_name, resource_attributes['host.name'] AS host,
       resource_attributes['cloud.region'] AS region, environment, scope_name,
       scope_attributes['acme.team'] AS team
FROM traces_latest ORDER BY service_name"
```

```text
       service_name       host    region environment           scope_name    team
acme-docs-assistant agent-7f9c us-west-2  production @acme/docs-assistant    docs
 acme-support-agent agent-7f9c us-west-2  production   acme.support_agent support
```

**Tables and allowed SQL.** Two tables are queryable: `traces_latest` has one row per span, and `traces` has every stored write. The columns are listed in [docs/storage-and-data-models.md](https://github.com/onehouseinc/SpurDB/blob/main/docs/storage-and-data-models.md#trace-table-schema). `attributes`, `resource_attributes` and `scope_attributes` expose the span, resource and scope maps and are read with subscripts such as `attributes['http.response.status_code']`; `events` is JSON text, read with `json_extract_string` and `json_array_length`. Only `SELECT` and `EXPLAIN` are accepted, with a fixed set of SQL functions; others are rejected with `function not allowed`.

**JDBC.** Tools such as DBeaver connect with Apache Arrow's Flight SQL JDBC driver at `jdbc:arrow-flight-sql://127.0.0.1:8815?useEncryption=false`.

### Browse traces in the SpurDB UI

Open <http://127.0.0.1:8080> in a browser. If SpurDB runs on a remote server such as an EC2 instance, forward the UI port over SSH instead of opening it to the network (the UI has no sign-in), then open the same URL on your machine:

```bash
ssh -L 8080:127.0.0.1:8080 <user>@<instance-address>
```

The UI opens on the Traces page with no sign-in. With the sample traces loaded:

- **Traces:** the 100 sample traces, newest first: 86 from `acme-support-agent` and 14 from `acme-docs-assistant`. Click one of `alice`'s traces to open its eleven spans: the agent, a conversation-history read, a customer lookup, the planning LLM call, the tool call with its HTTP request, an audit-log insert, the help center search and its embedding, a moderation check, and the answer. Select a span to see its input, output, **span attributes**, **events**, **details**, **resource attributes** and **scope attributes**. Attributes already shown as input, output or details are folded behind a "show …" link.
- **Failures:** add the **has error** filter to keep `bob`'s eight failed refunds. Select its `execute_tool issue_refund` span: **events** shows the `exception` with its type, message and stack trace. The screenshot in the [Quickstart](#quickstart) shows this view.
- **Observations:** all 994 spans; filter by type, such as `GENERATION` or `TOOL`, or by model. An observation is the UI's term for an individual span.
- **Sessions** and **Users:** 61 conversations and 7 users (`alice`, `bob`, `carol`, `dave`, `erin`, `frank`, `grace`), with token usage and cost. Click a session to see its traces.
- **Dashboard:** 100 traces, 994 observations, p95 latency, 8% of traces with errors (one failed refund per round), traces and errors per hour, latency by model, and cost by model.

Costs are estimates from the built-in model price list and are marked `est.`. The total reads `≥` because the embedding model has no listed price. Every page shows the last 24 hours by default; choose **7d** or **custom** for older traces. The UI has no sign-in; for deployments, see [access](https://github.com/onehouseinc/SpurDB/blob/main/docs/configurations.md#access).

## Benchmarks

**Writes.** One four-vCPU AWS EC2 `m9gd.xlarge` ran the writer, with tables on S3. Throughput measures uncompressed OTLP/protobuf request-body bytes for successfully acknowledged writes. The writer scales with the number of cores, so scale the writer instance vertically for higher throughput or as trace volume grows. Iceberg snapshot commits run asynchronously in the background while Parquet files are written concurrently, which amortizes commit overhead and keeps Iceberg throughput close to plain Parquet.

| Table format | Throughput (GB/s) | Spans/sec |
|---|---:|---:|
| Iceberg on S3 | 1.078 | 343,145 |
| Parquet on S3 | 1.062 | 353,672 |

**Queries.** One four-vCPU `m9gd.xlarge` ran the query service with embedded DuckDB 2.0 and memory and NVMe data caching, and served warm trace lookups. Each query selected one trace within one day:

| Measurement | 12 GB table | 250 GB table |
|---|---:|---:|
| Throughput with 50 concurrent clients (queries/sec) | 28.5 | 5.625 |
| CPU utilization during that test | 98.8% | over 99% |
| Warm single-client median latency, all columns | 189 ms | 565 ms |
| Warm single-client median latency, input, output and four metadata fields | 167 ms | 515 ms |
| Compressed Parquet in the selected day partition | about 1.7 GB | about 9 GB |

**Scaling.** Run query services on separate nodes and add replicas, or use engines such as Spark and Trino, to scale reads independently of the writer. Readers share access to the stored data and, for Iceberg, its catalog, as the [architecture diagram](#what-is-spurdb) shows. [docs/benchmarks.md](https://github.com/onehouseinc/SpurDB/blob/main/docs/benchmarks.md) has the setup, measurement windows and limitations behind these numbers.

## Build and deploy

### Build from source

These steps work on macOS and Linux and need about 30 GB of free disk space. The tool installers also add each tool to your shell profile, so new terminals find it; the `.` lines load it into the current terminal.

**Build tools.** Install a C and C++ compiler, Git and curl with the command for your system:

```bash
# macOS
xcode-select --install
```

```bash
# Debian or Ubuntu
sudo apt-get update && sudo apt-get install -y build-essential git curl
```

```bash
# Amazon Linux 2023, Fedora or RHEL
sudo dnf install -y gcc gcc-c++ git
```

**Rust.** Install it with rustup. The checkout pins Rust 1.98.0, which Cargo installs on first use:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
. "$HOME/.cargo/env"
```

**Node 24.** The UI is built with npm. Install Node with nvm:

```bash
curl -o- https://raw.githubusercontent.com/nvm-sh/nvm/v0.40.3/install.sh | bash
. "$HOME/.nvm/nvm.sh"
nvm install 24
```

**SpurDB.** Clone the repository, build the UI, and install the server. Build the UI first: `cargo install` embeds it in the server. The Rust build compiles DuckDB: about six minutes on a 10-core laptop, and about 25 minutes from a clean start on a 4-vCPU cloud instance. It leaves about 20 GB in `./target`, which the installed binary does not need; run `cargo clean` to reclaim it. The `spurdb` binary is installed in `~/.cargo/bin`, which rustup put on your `PATH`; run `spurdb` to list its commands.

```bash
git clone https://github.com/onehouseinc/SpurDB.git
cd SpurDB
npm --prefix dashboard ci
npm --prefix dashboard run build
cargo install --path . --locked
```

**SQL client.** The [SQL examples](#query-with-sql) need the Python ADBC driver. Create the Python environment in step 4 of the [Quickstart](#quickstart), or install uv with the commands below and use the uv form of the `spurdb_sql` function. Then continue from step 2 of the [Quickstart](#quickstart). To work on SpurDB itself, see [CONTRIBUTING.md](https://github.com/onehouseinc/SpurDB/blob/main/CONTRIBUTING.md).

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
. "$HOME/.local/bin/env"
```

### Deploy with Docker

The repository's `Dockerfile` builds one image that contains the writer, the query service and the UI. No image is published yet, so build it from a checkout. The build installs the released `spurdb` binary from PyPI and compiles nothing:

```bash
docker build --target runtime -t spurdb .
```

To build an image of the code in the checkout instead, which compiles SpurDB as in [Build from source](#build-from-source), add `-f Dockerfile.source`.

Run it with the four service ports published and a volume for the tables. The image's default command is `spurdb start-server --storage-path /data`. It runs as a non-root user (UID `10001`), keeps the query cache in `/tmp/spurdb-read-cache`, and has a health check on `/health`. It also exposes the operations ports `9464` and `9465`.

```bash
docker run --rm -p 4317:4317 -p 4318:4318 -p 8815:8815 -p 8080:8080 -v spurdb-data:/data spurdb
```

To store tables in object storage, replace the default command with `start-server --storage-path s3://my-bucket/spurdb`, pass the storage credentials to the container, and configure the Iceberg catalog: AWS Glue, a REST catalog, or a SQLite file on a mounted volume set with `SPURDB_ICEBERG_CATALOG_URI`. Without one, the default SQLite catalog file is `/data/spurdb-catalog.db` in the container, so mount a volume at `/data`: if that file is lost, the data files in the bucket are no longer in any table. See [Iceberg catalog and commits](https://github.com/onehouseinc/SpurDB/blob/main/docs/configurations.md#iceberg-catalog-and-commits).

**Kubernetes.** The manifests in `deploy/k8s/` use the same image: `spurdb.yaml` runs all services in one pod, and `spurdb-writer.yaml` with `spurdb-query-service.yaml` run the writer and the query service as separate deployments on shared storage and a shared catalog. See [Kubernetes manifests](https://github.com/onehouseinc/SpurDB/blob/main/docs/configurations.md#kubernetes-manifests). SpurDB has no authentication, so restrict access with a NetworkPolicy or a private Service.

## Current limits

- **No authentication.** The write endpoint, the SQL endpoint and the UI need no credentials, and every caller can read every trace. Restrict who can reach them at the network; see [access](https://github.com/onehouseinc/SpurDB/blob/main/docs/configurations.md#access).
- **Traces only.** SpurDB answers OTLP metrics and logs exports with `501` over HTTP and `UNIMPLEMENTED` over gRPC.
- **No compaction.** SpurDB does not yet compact the files it writes: each flush adds new Parquet files, so a long-lived Iceberg table needs periodic compaction by an engine with Iceberg maintenance support, such as Spark.
- **Read-only SQL.** The query service accepts `SELECT` and `EXPLAIN` with a fixed set of functions.
- **Some OTLP fields are not stored**, including span links and span kind. See [trace table attributes](https://github.com/onehouseinc/SpurDB/blob/main/docs/storage-and-data-models.md#trace-table-attributes).

## Docs

- [configurations.md](https://github.com/onehouseinc/SpurDB/blob/main/docs/configurations.md): service configuration reference
- [storage-and-data-models.md](https://github.com/onehouseinc/SpurDB/blob/main/docs/storage-and-data-models.md): where traces are stored (Iceberg or Parquet, catalogs, partitions), traces and spans, the trace table columns and attribute mappings
- [benchmarks.md](https://github.com/onehouseinc/SpurDB/blob/main/docs/benchmarks.md): writer and query results, setup and methodology

## Contributing

See [CONTRIBUTING.md](https://github.com/onehouseinc/SpurDB/blob/main/CONTRIBUTING.md) for when to open an issue, development setup, the checks to run, and the commit and pull request conventions.

## License

Apache License 2.0. See [LICENSE.txt](https://github.com/onehouseinc/SpurDB/blob/main/LICENSE.txt).
