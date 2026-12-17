// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! OTLP/gRPC export over a real listener: rows, limits, statuses and shutdown.

#![cfg(feature = "grpc")]

use arrow::array::{Array, StringArray};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prost::Message;
use spurdb::writer::endpoint::{router, Admission, AppState};
use spurdb::writer::local_storage::LocalStorage;
use spurdb::writer::rate_limiter::{RateLimitConfig, RateLimiter};
use spurdb::writer::sink::SinkError;
use spurdb::writer::storage_writer::StorageWriter;
use spurdb::writer::workers::{WorkerConfig, Workers};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{watch, Semaphore};
use tonic::codec::CompressionEncoding;
use tonic::transport::server::TcpIncoming;
use tower::ServiceExt;

fn worker_config() -> WorkerConfig {
    WorkerConfig {
        threads: 2,
        max_bytes: 1,
        max_delay: Duration::from_millis(20),
        ..Default::default()
    }
}

fn tempdir(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("grpc-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn state(dir: &Path, max_body_bytes: Option<usize>, rate: RateLimitConfig) -> AppState {
    let writer = Workers::from_url(dir.to_str().unwrap(), None, worker_config()).unwrap();
    state_with_writer(writer, max_body_bytes, rate)
}

fn state_with_writer(
    writer: Workers,
    max_body_bytes: Option<usize>,
    rate: RateLimitConfig,
) -> AppState {
    AppState {
        writer,
        max_body_bytes,
        metrics: None,
        rate_limiter: Arc::new(RateLimiter::new(rate)),
        admission: None,
    }
}

#[derive(Clone)]
struct GateStorage {
    inner: LocalStorage,
    entered: Arc<AtomicUsize>,
    release: Arc<Semaphore>,
    fail: Arc<AtomicBool>,
}

impl GateStorage {
    fn new(dir: &Path) -> Self {
        Self {
            inner: LocalStorage::new(dir),
            entered: Arc::new(AtomicUsize::new(0)),
            release: Arc::new(Semaphore::new(0)),
            fail: Arc::new(AtomicBool::new(false)),
        }
    }

    async fn wait_for_uploads(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.entered.load(Ordering::SeqCst) < count {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("an upload should start");
    }
}

#[async_trait::async_trait]
impl StorageWriter for GateStorage {
    async fn write(&self, path: &str, bytes: Vec<u8>) -> Result<(), SinkError> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        self.release.acquire().await.unwrap().forget();
        if self.fail.load(Ordering::SeqCst) {
            return Err(SinkError::Storage("injected upload failure".into()));
        }
        self.inner.write(path, bytes).await
    }
}

fn permissive() -> RateLimitConfig {
    RateLimitConfig {
        per_second: 1_000.0,
        burst: 1_000.0,
    }
}

fn export(trace: u8, span: u8) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![trace; 16],
                    span_id: vec![span; 8],
                    name: "grpc-call".into(),
                    start_time_unix_nano: 1_770_757_802_596_000_000,
                    end_time_unix_nano: 1_770_757_803_796_000_000,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

struct Running {
    addr: String,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

async fn start(state: AppState) -> Running {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(spurdb::writer::grpc::serve(incoming, state, async move {
        let mut rx = rx;
        let _ = rx.wait_for(|s| *s).await;
    }));
    Running {
        addr: addr.to_string(),
        stop,
        task,
    }
}

async fn start_with_limit(state: AppState, limit: usize) -> Running {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(spurdb::writer::grpc::serve_with_decode_limit(
        incoming,
        state,
        limit,
        async move {
            let mut rx = rx;
            let _ = rx.wait_for(|s| *s).await;
        },
    ));
    Running {
        addr: addr.to_string(),
        stop,
        task,
    }
}

async fn stop(server: Running) {
    let _ = server.stop.send(true);
    tokio::time::timeout(Duration::from_secs(10), server.task)
        .await
        .expect("gRPC listener did not stop")
        .unwrap()
        .unwrap();
}

async fn client(server: &Running) -> TraceServiceClient<tonic::transport::Channel> {
    TraceServiceClient::connect(format!("http://{}", server.addr))
        .await
        .unwrap()
}

fn all_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|e| e == "parquet") {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

fn column(path: &Path, name: &str) -> Vec<String> {
    let file = std::fs::File::open(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let values = batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("no column {name}"))
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        out.extend((0..values.len()).map(|i| values.value(i).to_string()));
    }
    out
}

fn rows_in(file: &Path) -> Vec<(String, String, String)> {
    let trace = column(file, "trace_id");
    let span = column(file, "span_id");
    let name = column(file, "name");
    trace
        .into_iter()
        .zip(span)
        .zip(name)
        .map(|((t, s), n)| (t, s, n))
        .collect()
}

async fn rows(dir: &Path) -> Vec<(String, String, String)> {
    let mut files = all_files(dir);
    assert_eq!(files.len(), 1, "expected one Parquet file in {dir:?}");
    rows_in(&files.pop().unwrap())
}

async fn all_rows(dir: &Path) -> Vec<(String, String, String)> {
    all_files(dir)
        .iter()
        .flat_map(|file| rows_in(file))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_and_http_write_the_same_rows() {
    let grpc_dir = tempdir("rows-grpc");
    let http_dir = tempdir("rows-http");
    let server = start(state(&grpc_dir, Some(1 << 20), permissive())).await;
    let response = client(&server)
        .await
        .export(export(0x11, 0x22))
        .await
        .unwrap()
        .into_inner();
    assert!(response.partial_success.is_none());
    assert_eq!(
        rows(&grpc_dir).await.len(),
        1,
        "export must be durable before shutdown"
    );
    stop(server).await;

    let http_state = state(&http_dir, Some(1 << 20), permissive());
    let response = router(http_state)
        .oneshot(
            axum::http::Request::post("/v1/traces")
                .header("content-type", "application/x-protobuf")
                .body(axum::body::Body::from(export(0x11, 0x22).encode_to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);

    assert_eq!(rows(&grpc_dir).await, rows(&http_dir).await);
    assert_eq!(rows(&grpc_dir).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_id_is_invalid_argument_and_writes_nothing() {
    let dir = tempdir("invalid");
    let server = start(state(&dir, None, permissive())).await;
    let mut request = export(0x33, 0x44);
    request.resource_spans[0].scope_spans[0].spans[0].span_id = vec![0; 8];
    let status = client(&server).await.export(request).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(all_files(&dir).is_empty(), "a rejected batch wrote a file");
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_over_the_decoding_limit_is_resource_exhausted_without_retry_info() {
    let dir = tempdir("oversized");
    let server = start(state(&dir, Some(1024), permissive())).await;
    let mut request = export(0x55, 0x66);
    request.resource_spans[0].scope_spans[0].spans[0].name = "x".repeat(8192);

    let plain = client(&server)
        .await
        .export(request.clone())
        .await
        .unwrap_err();
    assert_eq!(plain.code(), tonic::Code::ResourceExhausted);
    assert!(plain.details().is_empty());

    let gzip = client(&server)
        .await
        .send_compressed(CompressionEncoding::Gzip)
        .export(request)
        .await
        .unwrap_err();
    assert_eq!(gzip.code(), tonic::Code::ResourceExhausted);
    assert!(gzip.details().is_empty());

    assert!(all_files(&dir).is_empty());
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rate_limited_export_carries_retry_info() {
    let dir = tempdir("rate-limit");
    let rate = RateLimitConfig {
        per_second: 1.0,
        burst: 0.0,
    };
    let server = start(state(&dir, None, rate)).await;
    let status = client(&server)
        .await
        .export(export(0x77, 0x88))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);

    #[derive(Clone, PartialEq, prost::Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_types::Any>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct RetryInfo {
        #[prost(message, optional, tag = "1")]
        retry_delay: Option<prost_types::Duration>,
    }
    let rpc = RpcStatus::decode(status.details()).unwrap();
    assert_eq!(rpc.code, tonic::Code::ResourceExhausted as i32);
    let any = rpc.details.first().expect("RetryInfo must be in details");
    assert_eq!(any.type_url, "type.googleapis.com/google.rpc.RetryInfo");
    let retry = RetryInfo::decode(any.value.as_slice()).unwrap();
    assert!(retry.retry_delay.unwrap().seconds >= 1);
    assert!(all_files(&dir).is_empty());
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gzip_requests_are_accepted() {
    let dir = tempdir("gzip");
    let server = start(state(&dir, None, permissive())).await;
    client(&server)
        .await
        .send_compressed(CompressionEncoding::Gzip)
        .export(export(0x99, 0xaa))
        .await
        .unwrap();
    assert_eq!(
        rows(&dir).await.len(),
        1,
        "export must be durable before shutdown"
    );
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_gzip_exports_share_the_decode_limit() {
    let dir = tempdir("decode-limit");
    let server = start_with_limit(state(&dir, Some(1 << 20), permissive()), 1).await;
    let addr = server.addr.clone();
    let mut tasks = Vec::new();
    for i in 1..=8u8 {
        let addr = addr.clone();
        tasks.push(tokio::spawn(async move {
            let client = TraceServiceClient::connect(format!("http://{addr}"))
                .await
                .unwrap();
            client
                .send_compressed(CompressionEncoding::Gzip)
                .export(export(i, i))
                .await
                .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(all_rows(&dir).await.len(), 8);
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_is_shared_with_http() {
    let dir = tempdir("admission");
    let mut app_state = state(&dir, None, permissive());
    let admission = Arc::new(Admission::new(64));
    // A single over-budget request is admitted when idle; hold bytes to model a busy server.
    let _held = admission.admit(64).unwrap();
    app_state.admission = Some(admission);
    let server = start(app_state).await;
    let status = client(&server)
        .await
        .export(export(0xbb, 0xcc))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(all_files(&dir).is_empty());
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_flush_is_durable_when_export_returns() {
    let dir = tempdir("delayed");
    let writer = Workers::from_url(
        dir.to_str().unwrap(),
        None,
        WorkerConfig {
            threads: 2,
            max_bytes: 1 << 20,
            max_delay: Duration::from_millis(150),
            ..Default::default()
        },
    )
    .unwrap();
    let server = start(state_with_writer(writer, Some(1 << 20), permissive())).await;
    let mut client = client(&server).await;
    let started = Instant::now();
    client.export(export(0xa1, 0xa2)).await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(100),
        "export returned before the delayed flush: {elapsed:?}"
    );
    assert_eq!(
        rows(&dir).await.len(),
        1,
        "file must be durable when export returns, before shutdown"
    );
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_failure_is_not_acknowledged_as_success() {
    let dir = tempdir("upload-failure");
    let storage = GateStorage::new(&dir);
    storage.fail.store(true, Ordering::SeqCst);
    let workers = Workers::with_storage(Arc::new(storage.clone()), worker_config()).unwrap();
    let server = start(state_with_writer(
        workers.clone(),
        Some(1 << 20),
        permissive(),
    ))
    .await;
    let addr = server.addr.clone();
    let call = tokio::spawn(async move {
        let mut client = TraceServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        client.export(export(0xc1, 0xc2)).await
    });
    storage.wait_for_uploads(1).await;
    assert!(
        !call.is_finished(),
        "export acknowledged before upload finished"
    );
    storage.release.add_permits(1);
    let status = call.await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(all_files(&dir).is_empty(), "failed upload left a file");
    assert_eq!(workers.buffered_bytes(), 0);
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_an_export_does_not_drop_buffered_spans() {
    let dir = tempdir("cancel");
    let storage = GateStorage::new(&dir);
    let workers = Workers::with_storage(Arc::new(storage.clone()), worker_config()).unwrap();
    let server = start(state_with_writer(
        workers.clone(),
        Some(1 << 20),
        permissive(),
    ))
    .await;
    let addr = server.addr.clone();
    let call = tokio::spawn(async move {
        let mut client = TraceServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        client.export(export(0xe1, 0xe2)).await
    });
    storage.wait_for_uploads(1).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    storage.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while workers.buffered_bytes() > 0 || all_files(&dir).is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cancelled export's buffered spans must still become durable");
    assert_eq!(rows(&dir).await.len(), 1);
    stop(server).await;
}
