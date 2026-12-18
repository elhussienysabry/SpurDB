<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Benchmarks

On one AWS EC2 `m9gd.xlarge` (four vCPUs, 16 GiB of memory) writing to S3, the SpurDB writer averaged 1.078 GB/s with Iceberg and 1.062 GB/s with Parquet, measured as uncompressed OTLP/protobuf request-body bytes for successfully acknowledged writes. On another `m9gd.xlarge`, the query service returned one trace in a warm single-client median of 189 ms from a 12 GB table and 565 ms from a 250 GB table, and completed 28.5 and 5.625 queries/sec for 50 concurrent clients.

## Trace writer benchmarks

We stress-tested the SpurDB writer in two ways: the complete write path, using traces curated from real datasets, and its key components in isolation.

### End-to-end benchmarks

With all writer components running together, SpurDB averaged 1.062 GB/s with Parquet and 1.078 GB/s with Iceberg over the 300-second measurement window. These rates measure uncompressed OTLP/protobuf request-body bytes for successfully acknowledged writes.

| Table format | Avg CPU Utilization | OTLP requests/sec | Spans/sec | Throughput (GB/s) |
|---|---:|---:|---:|---:|
| Parquet on S3 | 98.70% | 1,565 | 353,672 | 1.062 |
| Iceberg on S3 | 98.92% | 1,517 | 343,145 | 1.078 |

![Write throughput on four vCPUs: Iceberg on S3 at 343K spans/sec and 1.078 GB/s, Parquet on S3 at 354K spans/sec and 1.062 GB/s](images/write-throughput.svg)

The chart rounds span rates to the nearest thousand. GB/s measures uncompressed request-body bytes for successful writes, not compressed bytes stored on S3.

Matching Parquet throughput with Iceberg requires handling the additional catalog and metadata work of publishing a snapshot. Snapshot publication runs asynchronously, allowing data-file writes to proceed independently of catalog commits once the files and their per-file recovery markers are written to S3. The markers let SpurDB reconcile uncommitted files after failures.

### Writer pipeline

The writer has two stages:

1. **Data preparation** transforms incoming trace records and deduplicates buffered records by trace and span. It builds columns directly in Apache Arrow's in-memory format and filters superseded rows when finalizing each batch. Keeping transformations in a columnar representation reduces intermediate row materialization and lets the loading stage pass Arrow batches directly to the Parquet encoder.
2. **Data loading** encodes and compresses the Arrow batches as Parquet and writes the files to object storage.

<img src="images/writer-pipeline.svg" alt="SpurDB writer pipeline: data preparation transforms, deduplicates and finalizes Arrow batches; data loading encodes Parquet and writes it to object storage" width="760">

SpurDB uses object storage as a write-ahead log (WAL), writing the Parquet files there before acknowledging a write. For Iceberg, the subsequent snapshot commit references those same files in place, avoiding a separate WAL-to-table copy or rewrite.

### Component benchmarks

We first benchmarked and optimized data preparation and data loading separately. The preparation benchmark measured trace decoding, transformations, deduplication checks and Arrow batch finalization. The loading benchmark started with ready Arrow batches and measured Parquet encoding, compression and completed S3 writes. Both stages reached almost 98% CPU utilization.

| Component | Average uncompressed Arrow throughput (MiB/s) |
|---|---:|
| Data preparation | 2,065 |
| Data loading | 5,350 |

### Setup

| Setting | Configuration |
|---|---|
| Writer | One AWS EC2 `m9gd.xlarge`, four vCPUs and 16 GiB of memory |
| Load generator | A separate `c7gn.2xlarge` with eight vCPUs, sized to keep the writer as the bottleneck and avoid the bandwidth limits encountered with standard EC2 instance types |
| Storage | S3 Standard in `us-west-2` |
| Parquet output | Standalone Parquet files on S3 |
| Iceberg output | Parquet data files and Iceberg metadata on S3, with a local SQLite catalog |
| Component measurement | 120 seconds per stage, after a 60-second warm-up |
| End-to-end measurement | 300 seconds |

### Workload

The trace dataset was curated from a mix of publicly available Hugging Face datasets, including [Toucan-1.5M](https://huggingface.co/datasets/Agent-Ark/Toucan-1.5M) and [SWE-smith trajectories](https://huggingface.co/datasets/SWE-bench/SWE-smith-trajectories). The load generator replayed the dataset as OTLP/protobuf trace requests. It offered more traffic than the writer could accept to keep the writer under sustained load; excess requests received rate-limit or overload responses.

## Trace query benchmarks

SpurDB exposes an ADBC-compatible Arrow Flight SQL endpoint and uses embedded DuckDB to query Iceberg tables. The SQL layer validates SQL and enforces query limits. Results stream back as Arrow record batches.

### Warm single-client latency

One client issued 102 back-to-back executions per pattern on each table, alternating between two trace IDs returning 28 and 89 spans. We excluded the first 12 executions, leaving 90 measured executions per pattern on each table.

| Query pattern | 12 GB P50 (ms) | 12 GB P95 (ms) | 250 GB P50 (ms) | 250 GB P95 (ms) |
|---|---:|---:|---:|---:|
| `SELECT * FROM traces WHERE trace_id = '…'` | 189 | 203 | 565 | 570 |
| `SELECT input, output, span_id, name, type, start_time FROM traces WHERE trace_id = '…'` | 167 | 190 | 515 | 523 |

![Warm single-client query latency: P50 and P95 for the full-trace and six-column queries on the 12 GB and 250 GB tables](images/query-latency.svg)

Both patterns include the day predicates shown in [Workload and validation](#workload-and-validation). These single-client latencies are separate from the 50-client throughput measurement. Memory and disk data caches were warm; there was no query-result cache.

### Trace ID bloom filters

With `SPURDB_TRACE_ID_BLOOM_FILTER=on`, new data files carry a Parquet bloom filter on `trace_id` with a 1% false-positive probability; the default is off. The cost and gain below are why it is opt-in. Trace IDs are effectively random, so a file's `min`/`max` statistics cannot skip it for an equality lookup; the filter lets the reader skip a row group when it proves the trace is absent.

On a local synthetic table of 1,000,000 spans with random 128-bit trace IDs, in 100 ZSTD Parquet files of 10,000 spans each (253 MB), the filter added 0.3 MB (0.12%) to the files and 9% to encode time. A warm `SELECT count(input) FROM read_parquet(…) WHERE trace_id = '…'` over all 100 files took 13.5 ms without the filter and 6.9 ms with it (49% lower, median of 10 runs). DuckDB scanned 1 of 100 row groups and read 3.1 MB instead of 50.6 MB. This is a local, warm-cache measurement of the filter itself; it is not directly comparable to the S3 numbers above.

`tests/read_path.rs` uses DuckDB's `parquet_bloom_probe` to assert that the filter excludes a non-matching row group, `tests/iceberg.rs` asserts that the Iceberg writer keeps the filter in its data file when it is enabled, and the writer's unit tests assert that the default files carry none.

### Concurrent query throughput

The throughput workload used ten distinct trace IDs and the six-column projection. Fifty clients issued back-to-back queries to keep the query service busy; these latency numbers include queueing at that concurrency. For the 12 GB table, we excluded 15 warm-up executions per query, then measured 60 executions per query: 600 queries over a 21.1-second window.

| Clients | Completed queries/sec | Avg CPU utilization | Avg latency (ms) | P50 (ms) | P99 (ms) | Errors |
|---:|---:|---:|---:|---:|---:|---:|
| 50 | 28.5 | 98.8% | 1,724 | 1,638 | 3,103 | 0 |

Latencies include query preparation, execution and consumption of the complete results over Flight SQL. Queries/sec counts completed queries divided by the measured wall-clock duration. This was a short warm-cache throughput test.

For the 250 GB table, the same 50 clients ran for three minutes, excluding the first minute. With the default cache budgets, the query service averaged 5.625 completed queries/sec at over 99% CPU utilization. Median end-to-end latency was 8.49 seconds and P95 was 12.82 seconds.

DuckDB parallelizes scans and operators across CPU cores, so additional cores can improve throughput when the queries expose enough parallel work. Additional reader instances can serve more concurrent clients while sharing object storage and a shared Iceberg catalog, such as Glue or a REST catalog. Each reader keeps its own local caches; scaling depends on the query and remaining storage, catalog and network bottlenecks.

### Query pipeline

<img src="images/query-pipeline.svg" alt="SpurDB query service pipeline: Flight SQL endpoint, SQL validation and query limits, embedded DuckDB 2.0, and a memory and NVMe cache in front of Iceberg on S3" width="760">

The reader caches Parquet data blocks in memory and on local disk through `cache_httpfs`, alongside file metadata, file handles and DuckDB's parsed Parquet metadata. Configuring a local cache directory enables both data-cache tiers. The default budgets are 10% of effective instance memory for cached blocks and 40% for DuckDB's buffer manager. Query results are not cached: each request runs through planning, execution and result transfer.

### Setup

| Setting | Configuration |
|---|---|
| Reader | One AWS EC2 `m9gd.xlarge`, four vCPUs, 16 GiB of memory and local NVMe storage |
| Query generator | A separate `m9g.medium`, using Python ADBC Flight SQL clients |
| Execution engine | Embedded DuckDB 2.0.0 |
| Storage | Iceberg on S3 in `us-west-2`, with a local SQLite catalog |
| Table stats | 12 GB across seven day partitions; 250 GB across 30 day partitions |
| Data cache | `cache_httpfs`: local NVMe backing with a bounded memory tier and 1 MiB blocks |
| Metadata cache | File metadata, file handles and parsed Parquet metadata enabled |
| Memory budgets | Cached blocks: 10% of effective memory; DuckDB buffer manager: 40% |
| Query-result cache | None |
| Throughput clients | 50 concurrent clients, each submitting its next query after consuming the previous result |
| Reader admission limit | 128 active queries (default) |
| CPU measurement | Reader process CPU normalized to all four vCPUs |

The 12 GB measurements used the DuckDB 2.0 reader development build. The engine, memory/disk caching, memory budgets and query admission used there are now reader defaults; no benchmark wrapper needs to enable them. That benchmark selected a local NVMe cache directory and reserved 20% of that filesystem; the default directory is `./spurdb-read-cache` with a 1 GiB free-space reserve. The 12 GB measurements have not been rerun against this production-defaults change. The 250 GB throughput measurement used the default cache budgets.

### Workload and validation

Both Iceberg tables contain the same agent-trace workload used for the writer benchmarks. Queries select all spans for one trace ID within the November 17 day partition. In the 12 GB table, that partition contains about 1.7 GB of ZSTD-compressed Parquet across 53 files and 2.17 million spans. In the 250 GB table, it contains about 9 GB across 332 files. We tested two projections: all columns, and model input/output along with four metadata fields (`span_id`, `name`, `type` and `start_time`). The actual SQL uses the `traces` view:

```sql
SELECT *
FROM traces
WHERE trace_id = '<trace_id>'
  AND start_time >= TIMESTAMP '2026-11-17 00:00:00'
  AND start_time < TIMESTAMP '2026-11-18 00:00:00';

SELECT input, output, span_id, name, type, start_time
FROM traces
WHERE trace_id = '<trace_id>'
  AND start_time >= TIMESTAMP '2026-11-17 00:00:00'
  AND start_time < TIMESTAMP '2026-11-18 00:00:00';
```

Clients fully consumed the results and checked returned row counts against independently verified counts. The single-client runs also checked trace IDs. All measured requests in the 12 GB runs succeeded. The day predicates restrict returned rows; strict file-level partition pruning was not confirmed in the 12 GB development build.
