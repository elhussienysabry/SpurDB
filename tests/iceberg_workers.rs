// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use futures::TryStreamExt;
use iceberg::io::Storage;
use spurdb::common::config::{CatalogKind, IcebergConfig};
use spurdb::common::error::SinkError;
use spurdb::common::schema::SchemaVersion;
use spurdb::writer::iceberg::IcebergWriter;
use spurdb::writer::local_storage::LocalStorage;
use spurdb::writer::otlp::{AnyValue, Attrs, Span};
use spurdb::writer::storage_writer::StorageWriter;
use spurdb::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
use spurdb::writer::workers::SpanWrite;
use spurdb::writer::workers::{WorkerConfig, Workers};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn config(tag: &str) -> IcebergConfig {
    let root = std::env::temp_dir().join(format!(
        "spurdb-ice-workers-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    IcebergConfig {
        schema_version: SchemaVersion::V1,
        namespace: "test".into(),
        table: "traces".into(),
        catalog: CatalogKind::Memory,
        catalog_uri: None,
        warehouse: format!("file://{}", root.display()),
        commit_interval: Duration::from_millis(20),
        expire_interval: None,
        expire_older_than: Duration::from_secs(86400),
        recovery_interval: None,
        recovery_min_age: Duration::ZERO,
        catalog_timeout: Duration::from_secs(2),
        commit_timeout: Duration::from_secs(2),
        s3_path_style_access: false,
    }
}
fn worker_config() -> WorkerConfig {
    WorkerConfig {
        threads: 2,
        max_bytes: 1,
        max_delay: Duration::from_millis(20),

        ..Default::default()
    }
}
fn span(id: &str) -> Span {
    Span {
        trace_id: "trace".into(),
        span_id: id.into(),
        name: "call".into(),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        end_time_unix_nano: 1_770_757_803_796_000_000,
        attributes: Attrs::from_iter([(
            "trace.observation.input".into(),
            AnyValue::Str(id.into()),
        )]),
        ..Default::default()
    }
}
async fn write(workers: &Workers, id: &str) -> Result<(), SinkError> {
    workers
        .write_spans(
            vec![span(id)],
            SpanWrite {
                written_at_micros: 1000,
                event_bytes: 64,
                body_bytes: 64,
            },
        )
        .await
}
async fn published(writer: &IcebergWriter, rows: usize) -> iceberg::table::Table {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let table = writer.catalog().load_table(writer.ident()).await.unwrap();
            if table.metadata().current_snapshot().is_some() {
                let batches: Vec<arrow::record_batch::RecordBatch> = table
                    .scan()
                    .build()
                    .unwrap()
                    .to_arrow()
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                if batches.iter().map(|b| b.num_rows()).sum::<usize>() == rows {
                    return table;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("snapshot publication timed out")
}

#[derive(Debug)]
struct RecordingCatalog {
    inner: Arc<dyn iceberg::Catalog>,
    threads: Arc<Mutex<Vec<String>>>,
    started: Arc<tokio::sync::Notify>,
    allow: Arc<tokio::sync::Semaphore>,
}
#[async_trait::async_trait]
impl iceberg::Catalog for RecordingCatalog {
    async fn update_table(
        &self,
        commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.threads.lock().unwrap().push(
            std::thread::current()
                .name()
                .unwrap_or("unnamed")
                .to_string(),
        );
        self.started.notify_one();
        let _permit = self.allow.acquire().await.unwrap();
        self.inner.update_table(commit).await
    }
    async fn list_namespaces(
        &self,
        parent: Option<&iceberg::NamespaceIdent>,
    ) -> iceberg::Result<Vec<iceberg::NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        n: &iceberg::NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(n, p).await
    }
    async fn get_namespace(
        &self,
        n: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(n).await
    }
    async fn namespace_exists(&self, n: &iceberg::NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(n).await
    }
    async fn update_namespace(
        &self,
        n: &iceberg::NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(n, p).await
    }
    async fn drop_namespace(&self, n: &iceberg::NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(n).await
    }
    async fn list_tables(
        &self,
        n: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<Vec<iceberg::TableIdent>> {
        self.inner.list_tables(n).await
    }
    async fn create_table(
        &self,
        n: &iceberg::NamespaceIdent,
        c: iceberg::TableCreation,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.create_table(n, c).await
    }
    async fn load_table(&self, t: &iceberg::TableIdent) -> iceberg::Result<iceberg::table::Table> {
        self.inner.load_table(t).await
    }
    async fn drop_table(&self, t: &iceberg::TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(t).await
    }
    async fn purge_table(&self, t: &iceberg::TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(t).await
    }
    async fn table_exists(&self, t: &iceberg::TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(t).await
    }
    async fn rename_table(
        &self,
        s: &iceberg::TableIdent,
        d: &iceberg::TableIdent,
    ) -> iceberg::Result<()> {
        self.inner.rename_table(s, d).await
    }
    async fn register_table(
        &self,
        t: &iceberg::TableIdent,
        m: String,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.register_table(t, m).await
    }
}

struct RecordingWriter {
    inner: Arc<IcebergWriter>,
    threads: Arc<Mutex<Vec<String>>>,
}
#[async_trait::async_trait]
impl TableWriter for RecordingWriter {
    fn encode(&self, input: EncodeInput<'_>) -> Result<EncodedFile, SinkError> {
        self.threads.lock().unwrap().push(
            std::thread::current()
                .name()
                .unwrap_or("unnamed")
                .to_string(),
        );
        let file = self.inner.encode(input)?;
        if let EncodedFile::Iceberg(file) = &file {
            let path = spurdb::common::config::local_path(file.data_file.file_path()).unwrap();
            assert!(
                !std::path::Path::new(&path).exists(),
                "encoding staged a disk file"
            );
            assert_eq!(file.bytes.len() as u64, file.data_file.file_size_in_bytes());
            assert_eq!(file.data_file.record_count(), 1);
        }
        Ok(file)
    }
    async fn persist(&self, file: EncodedFile) -> Result<(), SinkError> {
        self.inner.persist(file).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encoding_stays_on_workers_and_snapshot_commits_use_the_dedicated_thread() {
    let cfg = config("threads");
    let real = spurdb::common::catalog::memory_catalog(&cfg.warehouse)
        .await
        .unwrap();
    let threads = Arc::new(Mutex::new(Vec::new()));
    let started = Arc::new(tokio::sync::Notify::new());
    let allow = Arc::new(tokio::sync::Semaphore::new(0));
    let catalog = Arc::new(RecordingCatalog {
        inner: real,
        threads: threads.clone(),
        started: started.clone(),
        allow: allow.clone(),
    });
    let writer = Arc::new(IcebergWriter::with_catalog(&cfg, catalog).await.unwrap());
    let encoding = Arc::new(Mutex::new(Vec::new()));
    let workers = Workers::with_table_writer(
        Arc::new(RecordingWriter {
            inner: writer.clone(),
            threads: encoding.clone(),
        }),
        worker_config(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), write(&workers, "one"))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    assert!(
        writer
            .catalog()
            .load_table(writer.ident())
            .await
            .unwrap()
            .metadata()
            .current_snapshot()
            .is_none(),
        "200-equivalent durability waited for snapshot"
    );
    let markers = spurdb::writer::iceberg::markers::scan(
        writer.table().file_io(),
        writer.table().metadata().location(),
    )
    .await
    .unwrap();
    assert_eq!(markers.len(), 1);
    assert!(markers[0].1, "marker without data at durability completion");
    assert!(encoding
        .lock()
        .unwrap()
        .iter()
        .all(|name| name.starts_with("spurdb-writer-worker-threads-")));
    assert_eq!(
        &*threads.lock().unwrap(),
        &["spurdb-writer-committer-thread"]
    );
    allow.add_permits(1);
    let table = published(&writer, 1).await;
    assert_eq!(
        table.metadata().default_partition_spec().fields()[0].name,
        "start_time_day"
    );
    workers.drain().await.unwrap();
}

struct OrderedStorage {
    calls: Arc<Mutex<Vec<String>>>,
    fail_marker: bool,
    fail_after_data: bool,
    data_started: Option<Arc<tokio::sync::Notify>>,
    allow_data: Option<Arc<tokio::sync::Semaphore>>,
}
#[async_trait::async_trait]
impl StorageWriter for OrderedStorage {
    async fn write(&self, path: &str, bytes: Vec<u8>) -> Result<(), SinkError> {
        self.calls.lock().unwrap().push(path.to_string());
        if path.ends_with(".marker") && self.fail_marker {
            return Err(SinkError::Storage("marker failure".into()));
        }
        if path.ends_with(".parquet") {
            let (_, file) = path.split_once("/data/").unwrap();
            let marker_suffix = format!("/{}.marker", file.replace('/', "_"));
            assert!(
                self.calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|p| p.ends_with(&marker_suffix)),
                "data upload started before its marker"
            );
            if let Some(started) = &self.data_started {
                started.notify_one();
            }
            if let Some(allow) = &self.allow_data {
                let permit = allow.acquire().await.unwrap();
                permit.forget();
            }
        }
        LocalStorage::new("")
            .write(&spurdb::common::config::local_path(path).unwrap(), bytes)
            .await?;
        if path.ends_with(".parquet") && self.fail_after_data {
            return Err(SinkError::Storage(
                "lost response after durable data".into(),
            ));
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn marker_failure_never_uploads_data_or_acknowledges_the_request() {
    let cfg = config("marker-failure");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let writer = IcebergWriter::from_config(&cfg)
        .await
        .unwrap()
        .with_storage(Arc::new(OrderedStorage {
            calls: calls.clone(),
            fail_marker: true,
            fail_after_data: false,
            data_started: None,
            allow_data: None,
        }));
    let workers = Workers::with_table_writer(Arc::new(writer), worker_config()).unwrap();
    assert!(write(&workers, "one")
        .await
        .unwrap_err()
        .to_string()
        .contains("marker failure"));
    assert_eq!(workers.buffered_bytes(), 0);
    assert!(calls.lock().unwrap().iter().all(|p| p.ends_with(".marker")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_adopts_a_durable_file_lost_before_committer_handoff_without_duplicate_append() {
    let cfg = config("recovery");
    let writer = Arc::new(
        IcebergWriter::from_config(&cfg)
            .await
            .unwrap()
            .with_storage(Arc::new(OrderedStorage {
                calls: Arc::default(),
                fail_marker: false,
                fail_after_data: true,
                data_started: None,
                allow_data: None,
            })),
    );
    let workers = Workers::with_table_writer(writer.clone(), worker_config()).unwrap();
    assert!(write(&workers, "one").await.is_err());
    assert!(writer
        .catalog()
        .load_table(writer.ident())
        .await
        .unwrap()
        .metadata()
        .current_snapshot()
        .is_none());
    let threads = Arc::new(Mutex::new(Vec::new()));
    let catalog = Arc::new(RecordingCatalog {
        inner: writer.catalog(),
        threads: threads.clone(),
        started: Arc::new(tokio::sync::Notify::new()),
        allow: Arc::new(tokio::sync::Semaphore::new(1)),
    });
    let mut restart = cfg.clone();
    restart.catalog = CatalogKind::Sql;
    restart.recovery_interval = Some(Duration::from_millis(20));
    let recovering = IcebergWriter::with_catalog(&restart, catalog)
        .await
        .unwrap();
    published(&recovering, 1).await;
    assert_eq!(
        &*threads.lock().unwrap(),
        &["spurdb-writer-committer-thread"]
    );
    let table = recovering.table();
    assert!(
        spurdb::writer::iceberg::markers::scan(table.file_io(), table.metadata().location())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_during_data_upload_keeps_marker_and_records_owned_until_completion() {
    let cfg = config("cancel");
    let started = Arc::new(tokio::sync::Notify::new());
    let allow = Arc::new(tokio::sync::Semaphore::new(0));
    let writer = Arc::new(
        IcebergWriter::from_config(&cfg)
            .await
            .unwrap()
            .with_storage(Arc::new(OrderedStorage {
                calls: Arc::default(),
                fail_marker: false,
                fail_after_data: false,
                data_started: Some(started.clone()),
                allow_data: Some(allow.clone()),
            })),
    );
    let workers = Workers::with_table_writer(writer.clone(), worker_config()).unwrap();
    let sending = workers.clone();
    let request = tokio::spawn(async move { write(&sending, "one").await });
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    let markers = spurdb::writer::iceberg::markers::scan(
        writer.table().file_io(),
        writer.table().metadata().location(),
    )
    .await
    .unwrap();
    assert_eq!(markers.len(), 1);
    assert!(!markers[0].1, "data appeared before the gated write");
    request.abort();
    allow.add_permits(1);
    workers.drain().await.unwrap();
    assert_eq!(workers.buffered_bytes(), 0);
    published(&writer, 1).await;
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct SharedMemoryFactory {
    #[serde(skip)]
    storage: iceberg::io::MemoryStorage,
    #[serde(skip)]
    writes: Arc<Mutex<Vec<String>>>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct ObservedMemory {
    #[serde(skip)]
    storage: iceberg::io::MemoryStorage,
    #[serde(skip)]
    writes: Arc<Mutex<Vec<String>>>,
}
#[typetag::serde]
#[async_trait::async_trait]
impl Storage for ObservedMemory {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.storage.exists(path).await
    }
    async fn metadata(&self, path: &str) -> iceberg::Result<iceberg::io::FileMetadata> {
        self.storage.metadata(path).await
    }
    async fn read(&self, path: &str) -> iceberg::Result<bytes::Bytes> {
        self.storage.read(path).await
    }
    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn iceberg::io::FileRead>> {
        self.storage.reader(path).await
    }
    async fn write(&self, path: &str, bytes: bytes::Bytes) -> iceberg::Result<()> {
        self.writes.lock().unwrap().push(path.into());
        self.storage.write(path, bytes).await
    }
    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn iceberg::io::FileWrite>> {
        self.storage.writer(path).await
    }
    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        self.storage.delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        self.storage.delete_prefix(path).await
    }
    async fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, String>,
    ) -> iceberg::Result<()> {
        self.storage.delete_stream(paths).await
    }
    fn new_input(&self, path: &str) -> iceberg::Result<iceberg::io::InputFile> {
        self.storage.new_input(path)
    }
    fn new_output(&self, path: &str) -> iceberg::Result<iceberg::io::OutputFile> {
        Ok(iceberg::io::OutputFile::new(
            Arc::new(self.clone()),
            path.into(),
        ))
    }
}

#[typetag::serde]
impl iceberg::io::StorageFactory for SharedMemoryFactory {
    fn build(
        &self,
        _config: &iceberg::io::StorageConfig,
    ) -> iceberg::Result<Arc<dyn iceberg::io::Storage>> {
        Ok(Arc::new(ObservedMemory {
            storage: self.storage.clone(),
            writes: self.writes.clone(),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_paths_use_the_catalog_file_io_for_s3_and_gcs_without_local_staging() {
    use iceberg::CatalogBuilder;
    for scheme in ["s3", "gs"] {
        let mut cfg = config(scheme);
        cfg.warehouse = format!("{scheme}://spurdb-unit-test/warehouse");
        let catalog = iceberg::memory::MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(SharedMemoryFactory::default()))
            .load(
                "test",
                HashMap::from([(
                    iceberg::memory::MEMORY_CATALOG_WAREHOUSE.to_string(),
                    cfg.warehouse.clone(),
                )]),
            )
            .await
            .unwrap();
        let writer = Arc::new(
            IcebergWriter::with_catalog(&cfg, Arc::new(catalog))
                .await
                .unwrap(),
        );
        let workers = Workers::with_table_writer(writer.clone(), worker_config()).unwrap();
        write(&workers, scheme).await.unwrap();
        let table = published(&writer, 1).await;
        let tasks: Vec<_> = table
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert!(tasks[0]
            .data_file_path()
            .starts_with(&format!("{scheme}://")));
        assert_eq!(workers.buffered_bytes(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_markers_and_data_share_upload_slots_but_snapshot_commits_do_not() {
    use iceberg::CatalogBuilder;
    use spurdb::writer::object_storage::ObjectStorage;
    use spurdb::writer::upload_limiter::UploadLimiter;
    for scheme in ["s3", "gs"] {
        let mut cfg = config(&format!("upload-cap-{scheme}"));
        cfg.warehouse = format!("{scheme}://upload-cap/warehouse");
        let factory = SharedMemoryFactory::default();
        let writes = factory.writes.clone();
        let inner = iceberg::memory::MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(factory))
            .load(
                "test",
                HashMap::from([(
                    iceberg::memory::MEMORY_CATALOG_WAREHOUSE.to_string(),
                    cfg.warehouse.clone(),
                )]),
            )
            .await
            .unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let allow = Arc::new(tokio::sync::Semaphore::new(0));
        let catalog = Arc::new(RecordingCatalog {
            inner: Arc::new(inner),
            threads: Arc::new(Mutex::new(vec![])),
            started: started.clone(),
            allow: allow.clone(),
        });
        let uploads = Arc::new(UploadLimiter::new(1).unwrap());
        let held = uploads.acquire().await.unwrap();
        let writer = Arc::new(
            IcebergWriter::with_catalog(&cfg, catalog)
                .await
                .unwrap()
                .with_upload_limiter(uploads.clone()),
        );
        let workers = Workers::with_table_writer(writer.clone(), worker_config()).unwrap();
        let submitted = workers.clone();
        let job = tokio::spawn(async move { write(&submitted, "limited").await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!job.is_finished());
        assert!(
            !writes
                .lock()
                .unwrap()
                .iter()
                .any(|path| path.contains(".spurdb/markers") || path.ends_with(".parquet")),
            "markers cannot bypass the upload cap"
        );
        drop(held);
        tokio::time::timeout(Duration::from_secs(3), job)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .unwrap();
        let held = tokio::time::timeout(Duration::from_secs(1), uploads.acquire())
            .await
            .expect("publication must not hold an upload slot")
            .unwrap();
        let path = format!(
            "{}/extra-file.parquet",
            writer.table().metadata().location()
        );
        let storage = ObjectStorage::from_file_io(writer.table().file_io().clone())
            .with_upload_limiter(uploads.clone());
        let extra = tokio::spawn(async move { storage.write(&path, vec![1, 2, 3]).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !extra.is_finished(),
            "data-file uploads use the same limiter as markers"
        );
        drop(held);
        tokio::time::timeout(Duration::from_secs(3), extra)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        allow.add_permits(1);
        published(&writer, 1).await;
        workers.drain().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_iceberg_writes_do_not_consume_cloud_upload_slots() {
    use spurdb::writer::upload_limiter::UploadLimiter;
    let uploads = Arc::new(UploadLimiter::new(1).unwrap());
    let held = uploads.acquire().await.unwrap();
    let writer = Arc::new(
        IcebergWriter::from_config(&config("local-upload-cap"))
            .await
            .unwrap()
            .with_upload_limiter(uploads.clone()),
    );
    let workers = Workers::with_table_writer(writer.clone(), worker_config()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), write(&workers, "local"))
        .await
        .expect("local persistence must not wait for a cloud upload slot")
        .unwrap();
    published(&writer, 1).await;
    workers.drain().await.unwrap();
    drop(held);
}

// A marker named after the data file's whole path passed the filesystem's 255-byte name limit here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_storage_path_still_writes_publishes_and_clears_its_marker() {
    let short = config("long-path");
    let root = std::path::PathBuf::from(short.warehouse.trim_start_matches("file://"))
        .join("n".repeat(120))
        .join("n".repeat(120));
    std::fs::create_dir_all(&root).unwrap();
    let config = IcebergConfig {
        warehouse: format!("file://{}", root.display()),
        ..short
    };
    let writer = Arc::new(IcebergWriter::from_config(&config).await.unwrap());
    let workers = Workers::with_table_writer(writer.clone(), worker_config()).unwrap();
    write(&workers, "long").await.unwrap();
    let table = published(&writer, 1).await;
    let markers =
        std::path::PathBuf::from(table.metadata().location().trim_start_matches("file://"))
            .join(".spurdb/markers");
    tokio::time::timeout(Duration::from_secs(8), async {
        while std::fs::read_dir(&markers).unwrap().next().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the marker of a published file must be deleted");
    workers.drain().await.unwrap();
}
