// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

mod support;

use arrow::array::{Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use spurdb::writer::otlp::{AnyValue, Span};
use spurdb::writer::workers::SpanWrite;
use spurdb::writer::workers::{DedupKey, WorkerConfig, Workers};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

fn config() -> WorkerConfig {
    WorkerConfig {
        threads: 2,
        max_buffered_bytes: None,
        max_delay: Duration::from_millis(25),
        ..Default::default()
    }
}

fn span(id: &str) -> Span {
    Span {
        trace_id: "t1".into(),
        span_id: id.into(),
        name: format!("span-{id}"),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        attributes: [(
            "trace.observation.input".into(),
            AnyValue::Str("original".into()),
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    }
}

fn request(written_at: i64) -> SpanWrite {
    SpanWrite {
        written_at_micros: written_at,
        event_bytes: 100,
        body_bytes: 100,
    }
}

fn directory(name: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "spurdb-workers-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn files(path: &Path) -> Vec<PathBuf> {
    let mut result = Vec::new();
    for entry in std::fs::read_dir(path).unwrap().flatten() {
        if entry.path().is_dir() {
            result.extend(files(&entry.path()));
        } else if entry
            .path()
            .extension()
            .is_some_and(|extension| extension == "parquet")
        {
            result.push(entry.path());
        }
    }
    result
}

fn batches(path: &Path) -> Vec<arrow::record_batch::RecordBatch> {
    files(path)
        .into_iter()
        .flat_map(|file| {
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(file).unwrap())
                .unwrap()
                .build()
                .unwrap()
                .map(Result::unwrap)
        })
        .collect()
}

#[tokio::test]
async fn own_deadline_flushes_and_acknowledges_durable_v1_data_without_a_shared_timer() {
    let path = directory("timeout");
    let writer = Workers::from_url(path.to_str().unwrap(), None, config()).unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        writer.write_spans(vec![span("a"), span("b"), span("c")], request(1)),
    )
    .await
    .unwrap()
    .unwrap();
    let batches = batches(&path);
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        3
    );
    for batch in batches {
        spurdb::common::schema::validate_arrow_schema(
            batch.schema().as_ref(),
            spurdb::common::schema::SchemaVersion::V1,
        )
        .unwrap();
    }
    assert_eq!(writer.buffered_bytes(), 0);
    writer.drain().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn byte_threshold_flushes_without_waiting_for_a_long_timeout() {
    let path = directory("bytes");
    let writer = Workers::from_url(
        path.to_str().unwrap(),
        None,
        WorkerConfig {
            threads: 1,
            max_bytes: 1,
            max_delay: Duration::from_secs(60),
            ..config()
        },
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        writer.write_spans(vec![span("a")], request(1)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(batches(&path)[0].num_rows(), 1);
    assert_eq!(writer.buffered_bytes(), 0);
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn latest_complete_version_wins_and_does_not_inherit_older_input() {
    let path = directory("dedup");
    let writer = Workers::from_url(
        path.to_str().unwrap(),
        None,
        WorkerConfig {
            threads: 1,
            max_delay: Duration::from_secs(60),
            ..config()
        },
    )
    .unwrap();
    let mut tasks = Vec::new();
    for (written_at, name, input) in [
        (1, "old", Some("old-input")),
        (3, "newest", None),
        (2, "late-old", Some("stale-input")),
    ] {
        let mut row = span("a");
        row.name = name.into();
        row.attributes.clear();
        if let Some(input) = input {
            row.attributes.insert(
                "trace.observation.input".into(),
                AnyValue::Str(input.into()),
            );
        }
        let submitter = writer.clone();
        tasks.push(tokio::spawn(async move {
            submitter.write_spans(vec![row], request(written_at)).await
        }));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    writer.drain().await.unwrap();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let rows = batches(&path);
    assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
    let names = rows[0]
        .column_by_name("name")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(names.value(0), "newest");
    assert!(rows[0].column_by_name("input").unwrap().is_null(0));
    assert_eq!(writer.buffered_bytes(), 0);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn dedup_key_routes_every_project_trace_span_combination_consistently() {
    let key = DedupKey {
        trace_id: "t",
        span_id: "s",
    };
    assert_eq!(key.writer_index(7), key.writer_index(7));
    let destinations = (0..100)
        .map(|id| {
            DedupKey {
                trace_id: "t",
                span_id: &id.to_string(),
            }
            .writer_index(4)
        })
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(destinations.len(), 4);
}

#[derive(Debug)]
struct GateStore {
    inner: object_store::memory::InMemory,
    gate: tokio::sync::Semaphore,
    entered: std::sync::atomic::AtomicUsize,
    active: std::sync::atomic::AtomicUsize,
    maximum_active: std::sync::atomic::AtomicUsize,
    fail_next: std::sync::atomic::AtomicBool,
}

impl GateStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Default::default(),
            gate: tokio::sync::Semaphore::new(0),
            entered: 0.into(),
            active: 0.into(),
            maximum_active: 0.into(),
            fail_next: false.into(),
        })
    }

    async fn wait_for_uploads(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.entered.load(std::sync::atomic::Ordering::SeqCst) < count {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("upload should start");
    }
}

impl std::fmt::Display for GateStore {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("GateStore")
    }
}

struct ActiveUpload<'a>(&'a std::sync::atomic::AtomicUsize);
impl Drop for ActiveUpload<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for GateStore {
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        use std::sync::atomic::Ordering::SeqCst;
        let active = self.active.fetch_add(1, SeqCst) + 1;
        let _active = ActiveUpload(&self.active);
        self.maximum_active.fetch_max(active, SeqCst);
        self.entered.fetch_add(1, SeqCst);
        self.gate.acquire().await.unwrap().forget();
        if self.fail_next.swap(false, SeqCst) {
            return Err(object_store::Error::Generic {
                store: "test",
                source: std::io::Error::other("test upload failure").into(),
            });
        }
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(path, options).await
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(paths)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
    async fn rename_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn controlled(config: WorkerConfig) -> (Arc<GateStore>, Workers) {
    controlled_with_limit(
        config,
        spurdb::common::compute_resources::default_max_in_flight_file_uploads(),
    )
}
fn controlled_with_limit(config: WorkerConfig, maximum: usize) -> (Arc<GateStore>, Workers) {
    let store = GateStore::new();
    let storage = spurdb::writer::object_storage::ObjectStorage::with_store(
        store.clone(),
        object_store::path::Path::from("run"),
    )
    .with_upload_limiter(Arc::new(
        spurdb::writer::upload_limiter::UploadLimiter::new(maximum).unwrap(),
    ));
    let writer = Workers::with_storage(Arc::new(storage), config).unwrap();
    (store, writer)
}

fn submit(
    writer: &Workers,
    spans: Vec<Span>,
    written_at: i64,
) -> tokio::task::JoinHandle<Result<(), spurdb::writer::sink::SinkError>> {
    let writer = writer.clone();
    tokio::spawn(async move { writer.write_spans(spans, request(written_at)).await })
}

#[tokio::test]
async fn a_file_permit_is_held_until_upload_finishes_and_bounds_each_date_file() {
    let (store, writer) = controlled_with_limit(
        WorkerConfig {
            threads: 1,
            max_bytes: 1,
            ..config()
        },
        1,
    );
    let mut spans = Vec::new();
    for day in 0..3 {
        let mut row = span(&day.to_string());
        row.start_time_unix_nano += day * 86_400_000_000_000;
        spans.push(row);
    }
    let write = submit(&writer, spans, 1);
    for expected in 1..=3 {
        store.wait_for_uploads(expected).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            store.entered.load(std::sync::atomic::Ordering::SeqCst),
            expected
        );
        assert!(
            !write.is_finished(),
            "acknowledgement must wait for every date file"
        );
        store.gate.add_permits(1);
    }
    write.await.unwrap().unwrap();
    assert_eq!(
        store
            .maximum_active
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(writer.buffered_bytes(), 0);
}

#[tokio::test]
async fn a_worker_keeps_buffering_and_timing_out_while_its_previous_upload_is_pending() {
    let (store, writer) = controlled_with_limit(
        WorkerConfig {
            threads: 1,
            ..config()
        },
        2,
    );
    let first = submit(&writer, vec![span("first")], 1);
    store.wait_for_uploads(1).await;
    let second = submit(&writer, vec![span("second")], 2);
    store.wait_for_uploads(2).await;
    assert!(!first.is_finished() && !second.is_finished());
    store.gate.add_permits(2);
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(writer.buffered_bytes(), 0);
}

#[tokio::test]
async fn cancellation_does_not_drop_submitted_records_or_their_byte_reservations() {
    use futures::StreamExt;
    use object_store::ObjectStore;
    let (store, writer) = controlled(WorkerConfig {
        threads: 1,
        max_bytes: 1,
        ..config()
    });
    let write = submit(&writer, vec![span("cancelled")], 1);
    store.wait_for_uploads(1).await;
    write.abort();
    assert!(write.await.unwrap_err().is_cancelled());
    assert!(writer.buffered_bytes() > 0);
    store.gate.add_permits(1);
    writer.drain().await.unwrap();
    let files = store.list(None).collect::<Vec<_>>().await;
    assert_eq!(files.len(), 1);
    assert_eq!(writer.buffered_bytes(), 0);
}

#[tokio::test]
async fn upload_errors_fail_acknowledgement_and_release_memory_and_file_permits() {
    use std::sync::atomic::Ordering::SeqCst;
    let (store, writer) = controlled_with_limit(
        WorkerConfig {
            threads: 1,
            max_bytes: 1,
            ..config()
        },
        1,
    );
    store.fail_next.store(true, SeqCst);
    let write = submit(&writer, vec![span("failure")], 1);
    store.wait_for_uploads(1).await;
    store.gate.add_permits(1);
    assert!(write.await.unwrap().is_err());
    assert_eq!(writer.buffered_bytes(), 0);
    let retry = submit(&writer, vec![span("retry")], 2);
    store.wait_for_uploads(2).await;
    store.gate.add_permits(1);
    retry.await.unwrap().unwrap();
    assert_eq!(writer.buffered_bytes(), 0);
    assert_eq!(store.maximum_active.load(SeqCst), 1);
}

#[tokio::test]
async fn pipeline_byte_budget_rejects_new_work_before_queueing_it() {
    let (store, writer) = controlled(WorkerConfig {
        threads: 1,
        max_bytes: 1,
        max_buffered_bytes: Some(512),
        ..config()
    });
    let first = submit(&writer, vec![span("a")], 1);
    store.wait_for_uploads(1).await;
    let mut too_large = request(2);
    too_large.body_bytes = 512;
    assert!(matches!(
        writer.write_spans(vec![span("b")], too_large).await,
        Err(spurdb::writer::sink::SinkError::Overloaded { .. })
    ));
    store.gate.add_permits(1);
    first.await.unwrap().unwrap();
    assert_eq!(writer.buffered_bytes(), 0);
}

fn app(writer: Workers, rate: spurdb::writer::rate_limiter::RateLimitConfig) -> axum::Router {
    spurdb::writer::endpoint::router(spurdb::writer::endpoint::AppState {
        writer,
        max_body_bytes: Some(16 * 1024 * 1024),
        metrics: None,
        rate_limiter: Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(rate)),
        admission: Some(Arc::new(spurdb::writer::endpoint::Admission::new(
            16 * 1024 * 1024,
        ))),
    })
}

fn http_request() -> axum::http::Request<axum::body::Body> {
    axum::http::Request::builder().method("POST").uri("/v1/traces")
        .header("authorization", "Basic cGs6c2s=").header("content-type", "application/json")
        .body(axum::body::Body::from(r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000000001","spanId":"0000000000000001","name":"http","startTimeUnixNano":"1770757802596000000"}]}]}]}"#)).unwrap()
}

#[tokio::test]
async fn http_ack_waits_for_storage_and_existing_rate_limit_headers_are_preserved() {
    use tower::ServiceExt;
    let (store, writer) = controlled(WorkerConfig {
        threads: 1,
        max_bytes: 1,
        ..config()
    });
    let app = app(
        writer,
        spurdb::writer::rate_limiter::RateLimitConfig {
            per_second: 0.0001,
            burst: 1.0,
        },
    );
    let first_app = app.clone();
    let response = tokio::spawn(async move { first_app.oneshot(http_request()).await.unwrap() });
    store.wait_for_uploads(1).await;
    assert!(!response.is_finished());
    let rejected = app.oneshot(http_request()).await.unwrap();
    assert_eq!(rejected.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
    assert!(rejected.headers().contains_key("retry-after"));
    store.gate.add_permits(1);
    assert_eq!(response.await.unwrap().status(), axum::http::StatusCode::OK);
}

#[tokio::test]
async fn object_store_keys_preserve_traces_table_and_day_partition_hierarchy() {
    use futures::TryStreamExt;
    use object_store::{ObjectStore, ObjectStoreExt};
    for prefix in [
        object_store::path::Path::ROOT,
        object_store::path::Path::from("warehouse/team-a"),
    ] {
        let store = Arc::new(object_store::memory::InMemory::new());
        let writer = Workers::with_store(
            store.clone(),
            prefix.clone(),
            WorkerConfig {
                threads: 1,
                ..config()
            },
        )
        .unwrap();
        let mut rows = Vec::new();
        for (id, day) in [("first", 17), ("second", 17), ("third", 18)] {
            let mut row = span(id);
            row.start_time_unix_nano = chrono::NaiveDate::from_ymd_opt(2026, 11, day)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp() as u64
                * 1_000_000_000;
            rows.push(row);
        }
        writer.write_spans(rows, request(1)).await.unwrap();
        let table_prefix = prefix.clone().join("traces");
        let objects = store
            .list(Some(&table_prefix))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            objects.len(),
            2,
            "table prefix must discover both partition files: {prefix}"
        );
        let mut partitions = std::collections::BTreeMap::new();
        for object in objects {
            let parts = object
                .location
                .prefix_match(&prefix)
                .unwrap()
                .map(|part| part.as_ref().to_string())
                .collect::<Vec<_>>();
            assert_eq!(
                parts.len(),
                3,
                "expected traces/date=YYYY-MM-DD/file.parquet: {}",
                object.location
            );
            assert_eq!(parts[0], "traces");
            assert!(parts[2].starts_with("traces-") && parts[2].ends_with(".parquet"));
            assert!(!object.location.as_ref().contains("%2F"));
            let bytes = store
                .get(&object.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let count = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap()
                .map(|batch| batch.unwrap().num_rows())
                .sum::<usize>();
            partitions.insert(parts[1].clone(), count);
        }
        assert_eq!(
            partitions,
            std::collections::BTreeMap::from([
                ("date=2026-11-17".into(), 2),
                ("date=2026-11-18".into(), 1)
            ])
        );
        for day in ["date=2026-11-17", "date=2026-11-18"] {
            let partition = table_prefix.clone().join(day);
            assert_eq!(
                store
                    .list(Some(&partition))
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
                    .len(),
                1,
                "partition must be individually discoverable: {partition}"
            );
        }
    }
}

#[tokio::test]
async fn http_object_store_upload_path_creates_real_table_and_partition_directories() {
    use tower::ServiceExt;
    let root = directory("object-store-partitions");
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&root).unwrap());
    let writer = Workers::with_store(
        store,
        object_store::path::Path::from("warehouse"),
        WorkerConfig {
            threads: 1,
            ..config()
        },
    )
    .unwrap();
    let mut first = span("first");
    first.trace_id = "00000000000000000000000000000001".into();
    first.span_id = "0000000000000001".into();
    first.start_time_unix_nano = chrono::NaiveDate::from_ymd_opt(2026, 11, 17)
        .unwrap()
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp() as u64
        * 1_000_000_000;
    let mut second = span("second");
    second.trace_id = first.trace_id.clone();
    second.span_id = "0000000000000002".into();
    second.start_time_unix_nano = first.start_time_unix_nano + 86_400_000_000_000;
    let body = serde_json::json!({"resourceSpans": [{"scopeSpans": [{"spans": [
        {"traceId": first.trace_id, "spanId": first.span_id, "name": first.name, "startTimeUnixNano": first.start_time_unix_nano.to_string()},
        {"traceId": second.trace_id, "spanId": second.span_id, "name": second.name, "startTimeUnixNano": second.start_time_unix_nano.to_string()}
    ]}]}]}).to_string();
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header("authorization", "Basic cGs6c2s=")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body))
        .unwrap();
    let response = app(
        writer.clone(),
        spurdb::writer::rate_limiter::RateLimitConfig::default(),
    )
    .oneshot(request)
    .await
    .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    for day in ["date=2026-11-17", "date=2026-11-18"] {
        let partition = root.join("warehouse/traces").join(day);
        assert!(
            partition.is_dir(),
            "missing physical table/partition directory: {}",
            partition.display()
        );
        assert_eq!(files(&partition).len(), 1);
        assert_eq!(batches(&partition)[0].num_rows(), 1);
    }
    writer.drain().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn http_ack_waits_for_files_from_every_routed_writer() {
    use tower::ServiceExt;
    let (store, writer) = controlled_with_limit(
        WorkerConfig {
            threads: 2,
            max_bytes: 1,
            ..config()
        },
        2,
    );
    let ids = (0..2)
        .map(|wanted| {
            (0..100)
                .map(|id| format!("{:016x}", 1 + wanted * 100 + id))
                .find(|id| {
                    DedupKey {
                        trace_id: "00000000000000000000000000000001",
                        span_id: id,
                    }
                    .writer_index(2)
                        == wanted
                })
                .unwrap()
        })
        .collect::<Vec<_>>();
    let body = serde_json::json!({"resourceSpans": [{"scopeSpans": [{"spans": ids.iter().map(|id| serde_json::json!({
        "traceId":"00000000000000000000000000000001", "spanId":id, "name":"fanout", "startTimeUnixNano":"1770757802596000000"
    })).collect::<Vec<_>>()}]}]}).to_string();
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header("authorization", "Basic cGs6c2s=")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body))
        .unwrap();
    let app = app(
        writer.clone(),
        spurdb::writer::rate_limiter::RateLimitConfig::default(),
    );
    let response = tokio::spawn(async move { app.oneshot(request).await.unwrap() });
    store.wait_for_uploads(2).await;
    store.gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !response.is_finished(),
        "one writer finishing must not acknowledge another writer's records"
    );
    store.gate.add_permits(1);
    assert_eq!(response.await.unwrap().status(), axum::http::StatusCode::OK);
    assert_eq!(writer.buffered_bytes(), 0);
}

#[tokio::test]
async fn an_upload_failure_returns_http_503_instead_of_a_success_ack() {
    use tower::ServiceExt;
    let (store, writer) = controlled(WorkerConfig {
        threads: 1,
        max_bytes: 1,
        ..config()
    });
    store
        .fail_next
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let app = app(
        writer.clone(),
        spurdb::writer::rate_limiter::RateLimitConfig::default(),
    );
    let response = tokio::spawn(async move { app.oneshot(http_request()).await.unwrap() });
    store.wait_for_uploads(1).await;
    store.gate.add_permits(1);
    let response = response.await.unwrap();
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(response.headers()["content-type"], "application/json");
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let status: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status["code"], 14);
    assert!(!status["message"].as_str().unwrap().is_empty());
    assert_eq!(writer.buffered_bytes(), 0);
}

#[tokio::test]
async fn concurrent_http_retries_preserve_every_acknowledged_span_in_object_storage() {
    use futures::TryStreamExt;
    use object_store::{ObjectStore, ObjectStoreExt};
    use tower::ServiceExt;
    let (store, writer) = controlled_with_limit(
        WorkerConfig {
            threads: 4,
            max_bytes: 2048,
            max_delay: Duration::from_millis(10),
            ..config()
        },
        3,
    );
    store
        .fail_next
        .store(true, std::sync::atomic::Ordering::SeqCst);
    store.gate.add_permits(10_000);
    let app = app(
        writer.clone(),
        spurdb::writer::rate_limiter::RateLimitConfig::default(),
    );
    let make_request = |id: usize| {
        let body = serde_json::json!({"resourceSpans": [{"scopeSpans": [{"spans": [{
            "traceId":"00000000000000000000000000000001", "spanId":format!("{:016x}",id+1), "name":format!("operation-{id}"),
            "startTimeUnixNano":"1770757802596000000", "attributes":[
                {"key":"trace.observation.input","value":{"stringValue":format!("payload-{id}")}},
                {"key":"trace.project.id","value":{"stringValue":"untrusted-project"}}
            ]
        }]}]}]}).to_string();
        axum::http::Request::builder()
            .method("POST")
            .uri("/v1/traces")
            .header("authorization", "Basic cGs6c2s=")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body))
            .unwrap()
    };
    const REQUESTS: usize = 200;
    let mut calls = Vec::new();
    for id in 0..REQUESTS {
        let endpoint = app.clone();
        let request = make_request(id);
        calls.push(tokio::spawn(async move {
            (id, endpoint.oneshot(request).await.unwrap().status())
        }));
    }
    let mut retries = 0;
    for call in calls {
        let (id, status) = call.await.unwrap();
        if status != axum::http::StatusCode::OK {
            assert_eq!(status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
            retries += 1;
            assert_eq!(
                app.clone()
                    .oneshot(make_request(id))
                    .await
                    .unwrap()
                    .status(),
                axum::http::StatusCode::OK
            );
        }
    }
    assert!(
        retries > 0,
        "a fault must fire to exercise retry durability"
    );
    writer.drain().await.unwrap();
    let objects = store
        .list(Some(&object_store::path::Path::from(
            "run/traces/date=2026-02-10",
        )))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(!objects.is_empty());
    let mut found = std::collections::BTreeSet::new();
    for object in objects {
        let bytes = store
            .get(&object.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        for batch in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let column = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
            };
            for row in 0..batch.num_rows() {
                let id = column("span_id").value(row);
                let suffix = usize::from_str_radix(id, 16).unwrap() - 1;
                assert_eq!(column("name").value(row), format!("operation-{suffix}"));
                assert_eq!(column("input").value(row), format!("payload-{suffix}"));
                found.insert(id.to_string());
            }
        }
    }
    assert_eq!(
        found,
        (0..REQUESTS).map(|id| format!("{:016x}", id + 1)).collect()
    );
    assert_eq!(writer.buffered_bytes(), 0);
    assert!(
        store
            .maximum_active
            .load(std::sync::atomic::Ordering::SeqCst)
            <= 3
    );
}

#[tokio::test]
async fn worker_and_reference_parquet_files_agree_on_every_stored_column() {
    use spurdb::writer::sink::RowOut;
    let reference_path = directory("reference-parity");
    let worker_path = directory("worker-parity");
    let mut input = Vec::new();
    for id in 0..3 {
        let mut row = span(&id.to_string());
        row.start_time_unix_nano += (id % 2) * 86_400_000_000_000;
        row.end_time_unix_nano = row.start_time_unix_nano + 1_000_000;
        row.parent_span_id = if id == 0 { String::new() } else { "0".into() };
        row.status_code = Some(2);
        row.status_message = Some("test-status".into());
        row.scope_name = Some("test-sdk".into());
        row.scope_version = Some("1".into());
        row.attributes.extend([
            (
                "trace.observation.usage_details".into(),
                AnyValue::Str(r#"{"input":12,"output":9}"#.into()),
            ),
            (
                "trace.observation.cost_details".into(),
                AnyValue::Str(r#"{"input":0.1,"output":0.2}"#.into()),
            ),
            (
                "trace.observation.model.name".into(),
                AnyValue::Str("test-model".into()),
            ),
            (
                "trace.observation.model.parameters".into(),
                AnyValue::Str(r#"{"temperature":0.5,"options":[1,2]}"#.into()),
            ),
            (
                "trace.observation.metadata.user.plan".into(),
                AnyValue::Str("test-plan".into()),
            ),
            (
                "trace.observation.metadata.array".into(),
                AnyValue::Array(vec![AnyValue::Int(1), AnyValue::Str("two".into())]),
            ),
            (
                "trace.tags".into(),
                AnyValue::Array(vec![AnyValue::Str("z".into()), AnyValue::Str("a".into())]),
            ),
            ("session.id".into(), AnyValue::Str("session".into())),
            ("user.id".into(), AnyValue::Str("user".into())),
            (
                "trace.observation.output".into(),
                AnyValue::Str("result".into()),
            ),
        ]);
        row.resource_attributes = Arc::new(
            [
                ("service.name".into(), AnyValue::Str("test-service".into())),
                ("service.version".into(), AnyValue::Str("v1".into())),
                (
                    "deployment.environment.name".into(),
                    AnyValue::Str("test".into()),
                ),
            ]
            .into_iter()
            .collect(),
        );
        input.push(row);
    }
    let records = input
        .iter()
        .map(|span| {
            let mut row = spurdb::writer::convert::convert(span, 1234).record;
            row.columns
                .set_i64(spurdb::common::schema::col::EVENT_BYTES, 100);
            row
        })
        .collect::<Vec<_>>();
    let mut reference = support::TestParquetWriter::new(&reference_path);
    reference.append(&records).unwrap();
    reference.flush().unwrap();
    let writer = Workers::from_url(worker_path.to_str().unwrap(), None, config()).unwrap();
    writer.write_spans(input, request(1234)).await.unwrap();
    let normalized = |path: &Path| {
        let mut rows = std::collections::BTreeMap::new();
        for batch in batches(path) {
            assert_eq!(batch.num_columns(), 43);
            for index in 0..batch.num_rows() {
                let id = batch
                    .column_by_name("span_id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(index)
                    .to_string();
                let values = batch
                    .columns()
                    .iter()
                    .map(|column| format!("{:?}", column.slice(index, 1)))
                    .collect::<Vec<_>>();
                rows.insert(id, values);
            }
        }
        rows
    };
    assert_eq!(normalized(&worker_path), normalized(&reference_path));
    std::fs::remove_dir_all(reference_path).unwrap();
    std::fs::remove_dir_all(worker_path).unwrap();
}

#[tokio::test]
async fn encoding_proceeds_while_cloud_upload_slots_are_full() {
    use spurdb::writer::parquet::ParquetWriter;
    use spurdb::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
    use spurdb::writer::upload_limiter::UploadLimiter;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    struct ObservedEncoder {
        writer: ParquetWriter,
        encoded: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl TableWriter for ObservedEncoder {
        fn encode(
            &self,
            input: EncodeInput<'_>,
        ) -> Result<EncodedFile, spurdb::common::error::SinkError> {
            let file = self.writer.encode(input)?;
            self.encoded.fetch_add(1, SeqCst);
            Ok(file)
        }
        async fn persist(&self, file: EncodedFile) -> Result<(), spurdb::common::error::SinkError> {
            self.writer.persist(file).await
        }
    }
    let store = GateStore::new();
    let storage = spurdb::writer::object_storage::ObjectStorage::with_store(
        store.clone(),
        object_store::path::Path::from("encoding"),
    )
    .with_upload_limiter(Arc::new(UploadLimiter::new(1).unwrap()));
    let encoded = Arc::new(AtomicUsize::new(0));
    let writer = Workers::with_table_writer(
        Arc::new(ObservedEncoder {
            writer: ParquetWriter::new(Arc::new(storage)),
            encoded: encoded.clone(),
        }),
        WorkerConfig {
            threads: 1,
            max_bytes: 1,
            ..config()
        },
    )
    .unwrap();
    let first = submit(&writer, vec![span("one")], 1);
    store.wait_for_uploads(1).await;
    let second = submit(&writer, vec![span("two")], 2);
    tokio::time::timeout(Duration::from_secs(3), async {
        while encoded.load(SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("encoding must not wait for an upload permit");
    assert_eq!(
        store.entered.load(SeqCst),
        1,
        "the second encoded file waits outside the active-upload count"
    );
    assert!(!first.is_finished() && !second.is_finished());
    store.gate.add_permits(2);
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(store.maximum_active.load(SeqCst), 1);
    assert_eq!(writer.buffered_bytes(), 0);
}
