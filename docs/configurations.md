<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Configurations

SpurDB is configured with environment variables and the flags of `spurdb start-server`. An unset or empty variable takes its default. A malformed value stops the server at startup with an error that names the variable.

With no variables set, one process runs the writer, the query service and the dashboard, and stores traces in an Iceberg table with a local SQLite catalog.

Defaults that scale with cores or memory use the effective values, which respect Linux cgroup limits.

- [Command line](#command-line)
- [Server modes](#server-modes)
- [Access](#access)
- [Storage path](#storage-path)
- [Trace table configs](#trace-table-configs)
- [Iceberg catalog and commits](#iceberg-catalog-and-commits)
- [Writer](#writer)
- [Query service](#query-service)
- [Dashboard](#dashboard)
- [Logging and telemetry](#logging-and-telemetry)
- [Kubernetes manifests](#kubernetes-manifests)
- [Diagnostics](#diagnostics)

## Command line

```text
spurdb start-server --storage-path <path> [--services writer|query_service|writer,query_service]
spurdb load-sample-traces [--num-traces N] [--url URL] [--seed SEED]
spurdb help
```

| Command | Flag | Default | Description |
|---|---|---|---|
| `start-server` | `--storage-path` | required | Where tables are stored. See [Storage path](#storage-path) |
| `start-server` | `--services` | `writer,query_service` | Services this process runs. See [Server modes](#server-modes) |
| `load-sample-traces` | `--num-traces` | `100` | Synthetic agent traces to send, 1 to 10000. The default 100 traces hold 994 spans |
| `load-sample-traces` | `--url` | `http://127.0.0.1:4318` | Writer to send them to, as OTLP/JSON |
| `load-sample-traces` | `--seed` | `1` | Another seed produces a distinct set of traces |

`spurdb`, `spurdb help` and `spurdb --help` print the commands. See the [Quickstart](../README.md#load-sample-traces) for the sample traces.

## Server modes

`--services` selects what one process runs. The query service always includes the dashboard, and the dashboard cannot run alone. Only enabled services read their settings and open listeners.

| Mode | Listeners |
|---|---|
| `start-server`, or `start-server --services writer,query_service` | Write `:4318`, OTLP/gRPC `:4317`, Flight SQL `:8815`, dashboard `:8080`, query operations `:9464`, dashboard operations `:9465` |
| `start-server --services writer` | Write `:4318`, OTLP/gRPC `:4317` |
| `start-server --services query_service` | Flight SQL `:8815`, dashboard `:8080`, query operations `:9464`, dashboard operations `:9465` |

| Variable | Default | Listener |
|---|---|---|
| `SPURDB_WRITER_HOST` | `0.0.0.0:4318` | OTLP/HTTP writes at `/v1/traces`, plus `/health` and `/metrics` |
| `SPURDB_GRPC_ADDR` | `0.0.0.0:4317` | OTLP/gRPC `TraceService/Export`. `off` disables it. Shares the HTTP worker pool, rate limit and admission budget |
| `SPURDB_QUERY_HOST` | `0.0.0.0:8815` | Flight SQL (gRPC) |
| `SPURDB_DASHBOARD_HOST` | `0.0.0.0:8080` | Dashboard and its `/api/*` |
| `SPURDB_QUERY_METRICS_HOST` | `0.0.0.0:9464` | Query service `/health` and `/metrics` |
| `SPURDB_DASHBOARD_METRICS_ADDR` | `0.0.0.0:9465` | Dashboard `/health` and `/metrics` |

Each value is a bind host and port, and enabled listeners need distinct addresses. Clients connect to a reachable address, not `0.0.0.0` or `::`. Flight SQL has no HTTP health route; probe the operations listener instead.

When the writer and the query service run as separate processes, give both the same storage path, trace table settings and catalog. Each process reports its own metrics.

## Access

SpurDB has no authentication. Anyone who can reach the write endpoint can write traces, and anyone who can reach Flight SQL or the dashboard can read every trace. An `Authorization` header, or a Flight SQL username and password, is accepted and ignored. Restrict access at the network: bind the listeners to a private address (`SPURDB_WRITER_HOST`, `SPURDB_GRPC_ADDR`, `SPURDB_QUERY_HOST`, `SPURDB_DASHBOARD_HOST`), or put a firewall, security group or authenticating proxy in front.

## Storage path

`--storage-path` is required. It accepts a local directory, a `file://` URL, or an object-store URL: `s3://` (Amazon S3) or `gs://` (Google Cloud Storage). The trace table lives at:

```text
<storage-path>/<SPURDB_DATABASE_NAME>/traces/<SPURDB_TRACE_TABLE_NAME>
```

With the defaults and `--storage-path s3://my-bucket/spurdb`:

| `SPURDB_TABLE_FORMAT` | Files |
|---|---|
| `iceberg` (default) | `s3://my-bucket/spurdb/default_db/traces/traces_table/metadata/` and `.../data/start_time_day=<day>/`. The Iceberg namespace is `default_db` and the table is `traces_table`. SpurDB keeps its own files in `.../.spurdb/`, with recovery markers in `.spurdb/markers/` |
| `parquet` | `s3://my-bucket/spurdb/default_db/traces/traces_table/date=<day>/traces-*.parquet` |

Storage credentials come from the provider's standard environment variables or workload identity; see [Storage and data models](storage-and-data-models.md#credentials). Google Cloud Storage uses Application Default Credentials: a service account key file named by `GOOGLE_APPLICATION_CREDENTIALS`, the file written by `gcloud auth application-default login`, or the metadata server on Google Cloud. The query service reads `gs://` with an access token from those credentials and renews it every minute.

Azure URLs (`az://`, `azure://`, `abfss://`) are accepted only by the Parquet-format writer (`--services writer`). The Iceberg format and the query service do not support them.

For an S3-compatible endpoint that requires path-style URLs, such as MinIO, Cloudflare R2, an on-prem object store or a local emulator, set `SPURDB_S3_PATH_STYLE_ACCESS=on` in both the writer and the query service. It defaults to `off`, which uses virtual-hosted-style URLs. The query service applies the same setting to DuckDB reads.

An Iceberg catalog records a table's location when the table is created, so the storage path decides the location only for a new table. If the catalog already has a table with the same database and table name at another location, the writer and the query service refuse to start and name both locations. Start with the original `--storage-path`, or use a different `SPURDB_DATABASE_NAME`, `SPURDB_TRACE_TABLE_NAME` or catalog. This matters most with an object-store storage path, whose default SQLite catalog (`./spurdb-catalog.db`) is in the working directory and not under the storage path.

## Trace table configs

Use the same values in the writer and the query service.

| Variable | Default | Description |
|---|---|---|
| `SPURDB_TABLE_FORMAT` | `iceberg` | `iceberg`, or `parquet` for plain Parquet files with no catalog |
| `SPURDB_DATABASE_NAME` | `default_db` | Directory under the storage path and, for Iceberg, the namespace. 1 to 128 letters, digits or `_` |
| `SPURDB_TRACE_TABLE_NAME` | `traces_table` | Table directory and, for Iceberg, the table name. 1 to 128 letters, digits or `_`. The SQL name stays `traces` |
| `SPURDB_TRACE_TABLE_COMPRESSION` | `zstd` | Data-file compression: `zstd`, `zstd:<level>` (1 to 22), `lz4` or `none`. Dictionary encoding is always enabled |
| `SPURDB_TRACE_TABLE_SCHEMA_VERSION` | `V1` | Trace schema version. Only `V1` (43 columns) is supported |
| `SPURDB_TRACE_ID_BLOOM_FILTER` | `off` | Write a Parquet bloom filter on `trace_id`, so a reader can skip row groups that cannot hold a requested trace. It adds bytes and encode time to every file, so it is opt-in. See [benchmarks](benchmarks.md#trace-id-bloom-filters) |

## Iceberg catalog and commits

A write request returns `200` after its data files and recovery markers are durable. The writer publishes the Iceberg snapshot that makes those files visible to queries in the background, on the commit interval. If the writer stops before publishing, recovery finds the leftover markers, kept under `.spurdb/markers/` in the table directory, and commits their files. Markers are deleted only after confirmed publication.

| Variable | Default | Description |
|---|---|---|
| `SPURDB_ICEBERG_CATALOG` | `sql` | Catalog type: `sql` (SQLite), `rest` or `glue`. `memory` is writer-only, not durable, and meant for tests |
| `SPURDB_ICEBERG_CATALOG_URI` | SQLite file: `<storage-path>/catalog.db` for a local storage path, `./spurdb-catalog.db` for object storage | Endpoint for `rest` (required) or `glue`. With `sql`, a `sqlite://` URI that replaces the default file |
| `SPURDB_ICEBERG_COMMIT_INTERVAL_MS` | `2000` | How often snapshots are published. `0` publishes after every flush and may reduce performance |
| `SPURDB_ICEBERG_COMMIT_TIMEOUT_MS` | `30000` | Timeout for one snapshot commit attempt. Files of a failed attempt are retried or kept for recovery |
| `SPURDB_ICEBERG_CATALOG_TIMEOUT_MS` | `15000` | Timeout for each catalog call |
| `SPURDB_ICEBERG_RECOVERY_INTERVAL_MS` | `60000` | How often the writer commits files left unpublished, found through their markers. It also runs once at startup. `0` disables recovery |
| `SPURDB_ICEBERG_RECOVERY_MIN_AGE_MS` | the larger of `60000` and 3 × the commit interval | Age a marker must reach before recovery acts on it, so a commit in progress is left alone |
| `SPURDB_ICEBERG_EXPIRE_INTERVAL_MS` | `900000` | How often the writer expires snapshots and deletes the files only they referenced. `off` disables expiry |
| `SPURDB_ICEBERG_EXPIRE_OLDER_THAN_MS` | `86400000` | Snapshots older than this expire. The newest 10 are always kept |

## Writer

| Variable | Default | Description |
|---|---|---|
| `SPURDB_WRITER_NUM_THREADS` | effective core count | Worker threads. Each buffers, converts and encodes its own batch |
| `SPURDB_WRITER_NUM_IO_THREADS` | effective core count | Async I/O threads for request handling and uploads, shared by every service in the process |
| `SPURDB_BATCH_MAX_BYTES` | `134217728` (128 MiB) | Buffered bytes per worker that trigger a flush |
| `SPURDB_WRITER_BATCH_TIMEOUT_MS` | `250` | Flush a non-empty batch after this long, whatever its size. Encoding and upload take additional time |
| `SPURDB_MAX_BODY_BYTES` | `16777216` (16 MiB) | Largest decompressed write request over HTTP or gRPC. `off` removes the limit |
| `SPURDB_MAX_IN_FLIGHT_BYTES` | 10% of effective memory | Total body bytes of HTTP and gRPC requests being handled at once. `off` removes the limit. One request larger than the budget can run when the writer is idle |
| `SPURDB_MAX_BUFFERED_BYTES` | 10% of effective memory | Queued, buffered and flushing bytes at which the writer pushes back on new requests. `off` removes the limit. It is not a process memory cap |
| `SPURDB_RATE_LIMIT_PER_CORE` | `500` | Write requests per second per effective core |
| `SPURDB_RATE_LIMIT_PER_SECOND` | `SPURDB_RATE_LIMIT_PER_CORE` × effective cores | Write requests per second for the whole writer, shared by HTTP and gRPC. Overrides the per-core value |
| `SPURDB_RATE_LIMIT_BURST` | 2 × the requests-per-second limit | Burst allowance |
| `SPURDB_WRITER_MAX_IN_FLIGHT_FILE_UPLOADS` | 10 × effective core count | Concurrent file uploads to S3 or GCS. Iceberg marker and data-file uploads share the limit, and a multipart file holds one slot until all its parts complete |
| `SPURDB_MULTIPART_THRESHOLD_BYTES` | `off` | Encoded file size at which Parquet-format uploads switch to multipart, in 8 MiB parts. Minimum `8388608`. Multipart uploads lose the create-only guarantee of a single PUT |

## Query service

| Variable | Default | Description |
|---|---|---|
| `SPURDB_QUERY_TIMEOUT_MS` | `60000` | Timeout for each planning or execution call |
| `SPURDB_QUERY_MAX_ROWS` | `1000000` | Most rows a query returns |
| `SPURDB_MAX_CONCURRENT_QUERIES` | `128` | Queries planned or executed at once. Static metadata calls are exempt |
| `SPURDB_QUERY_CATALOG_PRE_FETCH_MS` | `1000` | How often the Iceberg catalog is refreshed in the background. `0` resolves it on every call. A failed refresh keeps the last good snapshot |
| `SPURDB_QUERY_FILE_CACHING_ENABLED` | `on` | Caches Parquet data in memory and on disk |
| `SPURDB_QUERY_CACHE_DIR` | `./spurdb-read-cache` | Cache and spill directory, one per query service, preferably on NVMe. The Docker image sets `/tmp/spurdb-read-cache` |
| `SPURDB_QUERY_CACHE_MEMORY_BYTES` | 10% of effective memory | Memory for cached file blocks, rounded down to 1 MiB blocks. Minimum 1 MiB |
| `SPURDB_QUERY_CACHE_MIN_FREE_DISK_BYTES` | `1073741824` (1 GiB) | Free space kept on the cache filesystem. Cached blocks are evicted to hold it |
| `SPURDB_QUERY_SERVICE_CACHE_MAX_FILE_HANDLES` | `1000` | Open remote-file handles kept in the cache. Size it to at least the data files a typical query reads after partition pruning |
| `SPURDB_QUERY_SERVICE_CACHE_MAX_METADATA_FILES` | `1000` | Remote files whose metadata is kept in the cache. Size it like the file-handle limit |

The four cache-sizing settings apply only when file caching is on.

## Dashboard

The dashboard runs with the query service, has no sign-in and works over plain HTTP; see [Access](#access).

| Variable | Default | Description |
|---|---|---|
| `SPURDB_DASHBOARD_QUERY_TIMEOUT_MS` | `75000` | Timeout for dashboard queries. Keep it above `SPURDB_QUERY_TIMEOUT_MS` so the query service reports its timeout first |
| `SPURDB_DASHBOARD_MODEL_PRICES` | built-in price list | Path to a TOML file of model prices (USD per input and output token), used to estimate cost for spans that carry none. It replaces the built-in list. See the [format](../src/dashboard/model-prices.toml) |

## Logging and telemetry

| Variable | Default | Description |
|---|---|---|
| `SPURDB_LOG_LEVEL` | `info,spurdb=debug` | Log level and per-module filters |
| `SPURDB_LOG_FORMAT` | human-readable | `json` switches to JSON logs |
| `SPURDB_EXPORT_TRACES_OTLP_ENDPOINT` | unset | OTLP/HTTP collector that receives SpurDB's own diagnostic spans. Do not point it at the same SpurDB instance |
| `SPURDB_EXPORT_TRACES_SAMPLE_RATIO` | `0.01` | Share of SpurDB's diagnostic traces exported, from `0` to `1` |

## Kubernetes manifests

The examples in `deploy/k8s/` all use the same image.

| Manifest | Mode | Apply |
|---|---|---|
| `spurdb.yaml` | All services in one pod (Deployment and Service `spurdb`) | Alone |
| `spurdb-writer.yaml` | `--services writer` (Deployment and Service `spurdb-writer`, ports 4318 and 4317) | Alone, or with `spurdb-query-service.yaml` |
| `spurdb-query-service.yaml` | `--services query_service` (Deployment and Service `spurdb-query-service`) | With `spurdb-writer.yaml` |

`spurdb.yaml` and `spurdb-writer.yaml` default to a pod-local `/data` emptyDir. For a split deployment, point the writer and the query service at the same shared storage and catalog. With object storage, set `SPURDB_ICEBERG_CATALOG` to `glue` or `rest` in every manifest of a split deployment: the default SQLite file, `/data/spurdb-catalog.db` in the image, is local to one pod. One pod can keep the default if `/data` is a persistent volume. With Iceberg, start the writer first so the table exists.

## Diagnostics

> **Do not use these settings in production.** Pipeline bypasses can acknowledge requests without writing their traces to storage. Failure injection deliberately causes write errors. These controls are for testing, debugging and benchmarking.

| Variable | Default | Description |
|---|---|---|
| `SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS` | `off` | Skips stages of the writer pipeline to isolate their cost: `off`, `put`, `encode`, `arrow`, `convert` or `decode` |
| `SPURDB_DEBUG_FAILURE_INJECTION` | disabled | Injects failures into writer stages with a given probability, as `stage:probability`, for example `decode:0.01,encode:0.005,put:0.02` |
