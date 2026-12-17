// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Workers own conversion, deadlines and encoding; Tokio owns uploads.

use crate::common::schema::SchemaVersion;
use crate::writer::arrow_batch::ColumnWriter;
use crate::writer::local_storage::LocalStorage;
use crate::writer::object_storage::ObjectStorage;
use crate::writer::otlp::Span;
use crate::writer::parquet::ParquetWriter;
use crate::writer::sink::{RowOut, SinkError};
use crate::writer::storage_writer::StorageWriter;
use crate::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
#[cfg(any(test, feature = "test-util"))]
use object_store::{path::Path as ObjectPath, ObjectStore};
use parquet::basic::Compression;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, OwnedRwLockReadGuard, RwLock};

#[derive(Clone, Copy)]
pub struct SpanWrite {
    pub written_at_micros: i64,
    pub event_bytes: i64,
    pub body_bytes: usize,
}

type Outcome = Result<(), String>;
type Completion = oneshot::Sender<Outcome>;
const QUEUE_CAPACITY: usize = 64;

#[derive(Hash)]
pub struct DedupKey<'a> {
    pub trace_id: &'a str,
    pub span_id: &'a str,
}

impl DedupKey<'_> {
    pub fn writer_index(&self, writers: usize) -> usize {
        let mut hash = DefaultHasher::new();
        self.hash(&mut hash);
        (hash.finish() % writers.max(1) as u64) as usize
    }
}

#[derive(Clone, Copy)]
pub struct WorkerConfig {
    pub threads: usize,
    pub max_bytes: usize,
    pub max_delay: Duration,
    pub max_buffered_bytes: Option<usize>,

    pub schema_version: SchemaVersion,
    pub compression: Compression,
    pub trace_id_bloom_filter: bool,
    pub ablate: crate::writer::diagnostics::ablate::Ablate,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            threads: crate::common::compute_resources::available_cores().get(),
            max_bytes: 128 * 1024 * 1024,
            max_delay: Duration::from_millis(250),
            max_buffered_bytes: Some(crate::common::compute_resources::default_byte_budget()),

            schema_version: SchemaVersion::default(),
            compression: Compression::ZSTD(Default::default()),
            trace_id_bloom_filter: false,
            ablate: crate::writer::diagnostics::ablate::Ablate::Off,
        }
    }
}

struct Budget {
    used: AtomicUsize,
    maximum: Option<usize>,
}

impl Budget {
    fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Reservation, SinkError> {
        let mut current = self.used.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(bytes).ok_or(SinkError::Overloaded {
                buffered: usize::MAX,
                limit: self.maximum.unwrap_or(usize::MAX),
            })?;
            if self.maximum.is_some_and(|maximum| next >= maximum) {
                return Err(SinkError::Overloaded {
                    buffered: next,
                    limit: self.maximum.unwrap(),
                });
            }
            match self.used.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(Reservation {
                        budget: self.clone(),
                        bytes,
                    })
                }
                Err(actual) => current = actual,
            }
        }
    }
}

struct Reservation {
    budget: Arc<Budget>,
    bytes: usize,
}

impl Reservation {
    fn resize(&mut self, bytes: usize) {
        if bytes >= self.bytes {
            self.budget
                .used
                .fetch_add(bytes - self.bytes, Ordering::AcqRel);
        } else {
            self.budget
                .used
                .fetch_sub(self.bytes - bytes, Ordering::AcqRel);
        }
        self.bytes = bytes;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

struct Append {
    spans: Vec<Span>,
    written_at: i64,
    event_bytes: i64,
    reservation: Reservation,
    completion: Completion,
}

enum Request {
    Append(Append),
    Flush(oneshot::Sender<Result<usize, String>>),
}

struct Shared {
    config: WorkerConfig,
    table_writer: Arc<dyn TableWriter>,
    runtime: tokio::runtime::Handle,
    budget: Arc<Budget>,
    records: AtomicUsize,
    writer_id: String,
}

struct Inner {
    // Drain must not overtake a canceled request still routing jobs to several queues.
    routing: Arc<RwLock<()>>,
    queues: Vec<mpsc::Sender<Request>>,
    shared: Arc<Shared>,
}

#[derive(Clone)]
pub struct Workers {
    inner: Arc<Inner>,
}

/// Storage rooted at `url`: an object store, or a local directory.
pub fn storage_for(
    url: &str,
    multipart_threshold: Option<usize>,
) -> Result<Arc<dyn StorageWriter>, SinkError> {
    Ok(if crate::common::config::is_object_url(url) {
        Arc::new(ObjectStorage::from_url(url, multipart_threshold)?)
    } else {
        Arc::new(LocalStorage::new(
            crate::common::config::local_path(url).unwrap_or_else(|| url.to_string()),
        ))
    })
}

impl Workers {
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_url(
        url: &str,
        multipart_threshold: Option<usize>,
        config: WorkerConfig,
    ) -> Result<Self, SinkError> {
        Self::with_storage(storage_for(url, multipart_threshold)?, config)
    }

    /// Parquet files under `<storage path>/<database>/<table type>/<table>`.
    pub fn for_parquet_table(
        table: &crate::common::config::TableLocation,
        storage: Arc<dyn StorageWriter>,
        config: WorkerConfig,
    ) -> Result<Self, SinkError> {
        Self::with_table_writer(
            Arc::new(ParquetWriter::for_table(storage, &table.table)),
            config,
        )
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn with_store(
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
        config: WorkerConfig,
    ) -> Result<Self, SinkError> {
        Self::with_storage(Arc::new(ObjectStorage::with_store(store, prefix)), config)
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn with_storage(
        storage: Arc<dyn StorageWriter>,
        config: WorkerConfig,
    ) -> Result<Self, SinkError> {
        Self::with_table_writer(Arc::new(ParquetWriter::new(storage)), config)
    }

    pub fn with_table_writer(
        table_writer: Arc<dyn TableWriter>,
        config: WorkerConfig,
    ) -> Result<Self, SinkError> {
        if config.threads == 0 || config.max_bytes == 0 || config.max_delay.is_zero() {
            return Err(SinkError::Storage(
                "worker counts, byte threshold and timeout must be positive".into(),
            ));
        }
        let runtime = tokio::runtime::Handle::current();
        let shared = Arc::new(Shared {
            config,
            table_writer,
            runtime,
            budget: Arc::new(Budget {
                used: AtomicUsize::new(0),
                maximum: config.max_buffered_bytes,
            }),
            records: AtomicUsize::new(0),
            writer_id: crate::writer::sink::writer_id(),
        });
        let mut queues = Vec::with_capacity(config.threads);
        for index in 0..config.threads {
            let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
            let context = shared.clone();
            std::thread::Builder::new()
                .name(format!("spurdb-writer-worker-threads-{index}"))
                .spawn(move || Worker::new(index, context).run(receiver))
                .map_err(|error| SinkError::Storage(format!("spawn writer: {error}")))?;
            queues.push(sender);
        }
        Ok(Self {
            inner: Arc::new(Inner {
                routing: Arc::new(RwLock::new(())),
                queues,
                shared,
            }),
        })
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn buffered_bytes(&self) -> usize {
        self.inner.shared.budget.used.load(Ordering::Acquire)
    }

    pub async fn drain(&self) -> Result<usize, SinkError> {
        let writer = self.clone();
        tokio::spawn(async move {
            let routing = writer.inner.routing.write().await;
            let mut results = Vec::new();
            for queue in &writer.inner.queues {
                let (send, receive) = oneshot::channel();
                queue
                    .send(Request::Flush(send))
                    .await
                    .map_err(|_| SinkError::Flush("writer stopped".into()))?;
                results.push(receive);
            }
            drop(routing);
            let mut records = 0;
            let mut failure = None;
            for response in results {
                match response.await {
                    Ok(Ok(count)) => records += count,
                    Ok(Err(error)) => failure = Some(error),
                    Err(_) => failure = Some("writer stopped during drain".into()),
                }
            }
            failure.map_or(Ok(records), |error| Err(SinkError::Flush(error)))
        })
        .await
        .map_err(|error| SinkError::Flush(format!("drain task: {error}")))?
    }

    async fn submit(
        &self,
        spans: Vec<Span>,
        written_at: i64,
        event_bytes: i64,
        body_bytes: usize,
        routing: OwnedRwLockReadGuard<()>,
    ) -> Result<(), SinkError> {
        if spans.is_empty() {
            return Ok(());
        }
        let count = spans.len();
        let mut groups = (0..self.inner.queues.len())
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        // Reserve the whole request before sending any of its writer jobs.
        let mut reservation = self.inner.shared.budget.reserve(body_bytes)?;
        for span in spans {
            let key = DedupKey {
                trace_id: &span.trace_id,
                span_id: &span.span_id,
            };
            let index = key.writer_index(groups.len());
            groups[index].push(span);
        }
        let mut completions = Vec::new();
        for (index, group) in groups.into_iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let charged = body_bytes.saturating_mul(group.len()) / count;
            reservation.bytes -= charged;
            let part = Reservation {
                budget: reservation.budget.clone(),
                bytes: charged,
            };
            let (send, receive) = oneshot::channel();
            self.inner.queues[index]
                .send(Request::Append(Append {
                    spans: group,
                    written_at,
                    event_bytes,
                    reservation: part,
                    completion: send,
                }))
                .await
                .map_err(|_| SinkError::Flush("writer stopped".into()))?;
            completions.push(receive);
        }
        drop(reservation);
        drop(routing);
        let mut failure = None;
        for completion in completions {
            match completion.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failure = Some(error),
                Err(_) => failure = Some("writer stopped before its records became durable".into()),
            }
        }
        failure.map_or(Ok(()), |error| Err(SinkError::Flush(error)))
    }
}

impl Workers {
    pub async fn write_spans(&self, spans: Vec<Span>, request: SpanWrite) -> Result<(), SinkError> {
        let writer = self.clone();
        let routing = self.inner.routing.clone().read_owned().await;
        tokio::spawn(async move {
            writer
                .submit(
                    spans,
                    request.written_at_micros,
                    request.event_bytes,
                    request.body_bytes,
                    routing,
                )
                .await
        })
        .await
        .map_err(|error| SinkError::Flush(format!("write task: {error}")))?
    }

    pub fn buffered_records(&self) -> usize {
        self.inner.shared.records.load(Ordering::Acquire)
    }
}

struct Worker {
    index: usize,
    shared: Arc<Shared>,
    columns: ColumnWriter,
    opened: Option<Instant>,
    bytes: usize,
    completions: Vec<Completion>,
    reservations: Vec<Reservation>,
    pending: Vec<tokio::task::JoinHandle<Result<usize, String>>>,
    sequence: u64,
}

impl Worker {
    fn new(index: usize, shared: Arc<Shared>) -> Self {
        let columns = ColumnWriter::new(shared.config.schema_version);
        Self {
            index,
            shared,
            columns,
            opened: None,
            bytes: 0,
            completions: Vec::new(),
            reservations: Vec::new(),
            pending: Vec::new(),
            sequence: 0,
        }
    }

    fn run(mut self, mut queue: mpsc::Receiver<Request>) {
        loop {
            if self
                .opened
                .is_some_and(|opened| opened.elapsed() >= self.shared.config.max_delay)
            {
                self.flush("timer");
            }
            self.pending.retain(|job| !job.is_finished());
            let command = self.shared.runtime.block_on(async {
                if let Some(opened) = self.opened {
                    tokio::time::timeout(
                        self.shared
                            .config
                            .max_delay
                            .saturating_sub(opened.elapsed()),
                        queue.recv(),
                    )
                    .await
                    .map_err(|_| ())
                } else {
                    Ok(queue.recv().await)
                }
            });
            match command {
                Err(()) => continue,
                Ok(Some(Request::Append(job))) => self.append(job),
                Ok(Some(Request::Flush(reply))) => {
                    self.flush("forced");
                    let pending = std::mem::take(&mut self.pending);
                    self.shared.runtime.spawn(async move {
                        let result = collect_uploads(pending).await;
                        let _ = reply.send(result);
                    });
                }
                Ok(None) => {
                    self.flush("forced");
                    break;
                }
            }
        }
    }

    fn append(&mut self, mut job: Append) {
        if self.opened.is_none() {
            self.opened = Some(Instant::now());
        }
        let before = self.columns.appended_bytes();
        let rows = self.columns.rows();
        for span in job.spans {
            if !self
                .columns
                .claim_key_parts(&span.trace_id, &span.span_id, job.written_at)
            {
                continue;
            }
            crate::writer::convert::convert_into(&span, job.written_at, &mut self.columns);
            self.columns
                .set_i64(crate::common::schema::col::EVENT_BYTES, job.event_bytes);
            self.columns.end_row();
        }
        let added = self.columns.appended_bytes() - before;
        self.shared
            .records
            .fetch_add(self.columns.rows() - rows, Ordering::AcqRel);
        job.reservation.resize(added);
        self.bytes += added;
        self.completions.push(job.completion);
        self.reservations.push(job.reservation);
        if self.bytes >= self.shared.config.max_bytes {
            self.flush("size");
        }
    }

    fn flush(&mut self, reason: &'static str) {
        if self.completions.is_empty() {
            return;
        }
        let started = Instant::now();
        let columns = std::mem::replace(
            &mut self.columns,
            ColumnWriter::new(self.shared.config.schema_version),
        );
        let rows = columns.rows();
        self.shared.records.fetch_sub(rows, Ordering::AcqRel);
        let completions = std::mem::take(&mut self.completions);
        let reservations = std::mem::take(&mut self.reservations);
        self.bytes = 0;
        self.opened = None;
        let sequence = self.sequence;
        self.sequence += 1;
        let mut uploads = Vec::new();
        let encoded = (|| -> Result<(), SinkError> {
            if self
                .shared
                .config
                .ablate
                .skips(crate::writer::diagnostics::ablate::Ablate::Arrow)
            {
                return Ok(());
            }
            let Some(batch) = columns.finish()? else {
                return Ok(());
            };
            if self
                .shared
                .config
                .ablate
                .skips(crate::writer::diagnostics::ablate::Ablate::Encode)
            {
                return Ok(());
            }
            for (day, batches) in crate::writer::partition::split_by_day(&[batch.batch])? {
                let name = format!(
                    "traces-{}-{}-{sequence:010}.parquet",
                    self.shared.writer_id, self.index
                );
                let file = crate::common::telemetry::time_sink_stage("encode", || {
                    self.shared.table_writer.encode(EncodeInput {
                        name: &name,
                        day,
                        batches: &batches,
                        compression: self.shared.config.compression,
                        schema_version: self.shared.config.schema_version,
                        trace_id_bloom_filter: self.shared.config.trace_id_bloom_filter,
                    })
                })?;
                crate::common::telemetry::record_object_written(file.byte_len());
                let table_writer = self.shared.table_writer.clone();
                uploads.push(
                    self.shared.runtime.spawn(upload_file(
                        table_writer,
                        file,
                        self.shared
                            .config
                            .ablate
                            .skips(crate::writer::diagnostics::ablate::Ablate::Put),
                    )),
                );
            }
            Ok(())
        })();
        self.pending.push(self.shared.runtime.spawn(async move {
            let mut failure = encoded.err().map(|error| error.to_string());
            for upload in uploads {
                match upload.await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => failure = Some(error.to_string()),
                    Err(error) => failure = Some(format!("upload task: {error}")),
                }
            }
            crate::common::telemetry::record_flush(started.elapsed().as_secs_f64(), rows, reason);
            drop(reservations);
            let result = failure.map_or(Ok(()), Err);
            for completion in completions {
                let _ = completion.send(result.clone());
            }
            result.map(|_| rows)
        }));
    }
}

async fn upload_file(
    table_writer: Arc<dyn TableWriter>,
    file: EncodedFile,
    skip_put: bool,
) -> Result<(), SinkError> {
    if skip_put {
        return Ok(());
    }
    table_writer.persist(file).await
}

async fn collect_uploads(
    pending: Vec<tokio::task::JoinHandle<Result<usize, String>>>,
) -> Result<usize, String> {
    let mut count = 0;
    let mut failure = None;
    for upload in pending {
        match upload.await {
            Ok(Ok(rows)) => count += rows,
            Ok(Err(error)) => failure = Some(error),
            Err(error) => failure = Some(format!("flush task: {error}")),
        }
    }
    failure.map_or(Ok(count), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn each_worker_queue_is_bounded_at_64_jobs_while_encoding_is_blocked() {
        use futures::TryStreamExt;
        let store = Arc::new(object_store::memory::InMemory::new());
        struct GatedEncoder {
            writer: ParquetWriter,
            entered: tokio::sync::Notify,
            released: std::sync::Mutex<bool>,
            wake: std::sync::Condvar,
        }
        #[async_trait::async_trait]
        impl TableWriter for GatedEncoder {
            fn encode(&self, input: EncodeInput<'_>) -> Result<EncodedFile, SinkError> {
                self.entered.notify_one();
                let mut released = self.released.lock().unwrap();
                while !*released {
                    released = self.wake.wait(released).unwrap();
                }
                drop(released);
                self.writer.encode(input)
            }
            async fn persist(&self, file: EncodedFile) -> Result<(), SinkError> {
                self.writer.persist(file).await
            }
        }
        let gate = Arc::new(GatedEncoder {
            writer: ParquetWriter::new(Arc::new(ObjectStorage::with_store(
                store.clone(),
                ObjectPath::from("run"),
            ))),
            entered: tokio::sync::Notify::new(),
            released: std::sync::Mutex::new(false),
            wake: std::sync::Condvar::new(),
        });
        let writer = Workers::with_table_writer(
            gate.clone(),
            WorkerConfig {
                threads: 1,
                max_bytes: 1,
                max_buffered_bytes: None,
                ..WorkerConfig::default()
            },
        )
        .unwrap();
        let command = |id: usize| {
            let (completion, _) = oneshot::channel();
            Request::Append(Append {
                spans: vec![Span {
                    trace_id: "t".into(),
                    span_id: id.to_string(),
                    name: id.to_string(),
                    start_time_unix_nano: 1000,
                    ..Default::default()
                }],
                written_at: 1,
                event_bytes: 100,
                reservation: writer.inner.shared.budget.reserve(100).unwrap(),
                completion,
            })
        };
        let queue = &writer.inner.queues[0];
        assert_eq!(queue.max_capacity(), 64);
        queue.send(command(0)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), gate.entered.notified())
            .await
            .unwrap();
        for id in 1..=QUEUE_CAPACITY {
            queue.send(command(id)).await.unwrap();
        }
        assert_eq!(queue.capacity(), 0);
        assert!(matches!(
            queue.try_send(command(1000)),
            Err(mpsc::error::TrySendError::Full(_))
        ));
        *gate.released.lock().unwrap() = true;
        gate.wake.notify_all();
        writer.drain().await.unwrap();
        assert_eq!(writer.buffered_bytes(), 0);
        assert_eq!(
            store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            QUEUE_CAPACITY + 1
        );
    }
}
