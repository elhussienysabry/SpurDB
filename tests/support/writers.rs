// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![allow(dead_code)]

use arrow::record_batch::RecordBatch;
use futures::TryStreamExt;
use iceberg::table::Table;
use iceberg::{Catalog, TableIdent};
use parquet::basic::Compression;
use spurdb::common::config::{CatalogKind, IcebergConfig};
use spurdb::common::schema::SchemaVersion;
use spurdb::writer::arrow_batch::TableBatch;
use spurdb::writer::iceberg::IcebergWriter;
use spurdb::writer::local_storage::LocalStorage;
use spurdb::writer::parquet::ParquetWriter;
use spurdb::writer::sink::{SinkError, SpanRecord};
use spurdb::writer::storage_writer::StorageWriter;
use spurdb::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
use std::sync::Arc;
use std::time::Duration;

pub struct FileFixture {
    writer: Arc<dyn TableWriter>,
    batches: Vec<RecordBatch>,
    compression: Compression,
    schema_version: SchemaVersion,
    trace_id_bloom_filter: bool,
    id: String,
    sequence: u64,
}

impl FileFixture {
    fn new(writer: Arc<dyn TableWriter>, schema_version: SchemaVersion) -> Self {
        Self {
            writer,
            batches: vec![],
            compression: Compression::ZSTD(Default::default()),
            schema_version,
            trace_id_bloom_filter: false,
            id: spurdb::writer::sink::writer_id(),
            sequence: 0,
        }
    }
    fn append(&mut self, records: &[SpanRecord]) -> Result<(), SinkError> {
        self.append_batches(&spurdb::writer::arrow_batch::build(records)?)
    }
    fn append_batches(&mut self, batches: &[TableBatch]) -> Result<(), SinkError> {
        for batch in batches {
            self.batches.push(batch.batch.clone());
        }
        Ok(())
    }
    fn prepare(&mut self) -> Result<(usize, Vec<EncodedFile>), SinkError> {
        let batches = std::mem::take(&mut self.batches);
        let rows = batches.iter().map(RecordBatch::num_rows).sum();
        let mut files = vec![];
        for (day, batches) in spurdb::writer::partition::split_by_day(&batches)? {
            let name = format!("traces-{}-{:010}.parquet", self.id, self.sequence);
            self.sequence += 1;
            files.push(self.writer.encode(EncodeInput {
                name: &name,
                day,
                batches: &batches,
                compression: self.compression,
                schema_version: self.schema_version,
                trace_id_bloom_filter: self.trace_id_bloom_filter,
            })?);
        }
        Ok((rows, files))
    }
}

pub struct TestParquetWriter(FileFixture);
impl TestParquetWriter {
    pub fn new(root: impl AsRef<std::path::Path>) -> Self {
        Self::with_storage(Arc::new(LocalStorage::new(root)))
    }
    pub fn with_storage(storage: Arc<dyn StorageWriter>) -> Self {
        Self(FileFixture::new(
            Arc::new(ParquetWriter::new(storage)),
            SchemaVersion::V1,
        ))
    }
    pub fn schema_version(mut self, version: SchemaVersion) -> Self {
        self.0.schema_version = version;
        self
    }
    pub fn compression(mut self, compression: Compression) -> Self {
        self.0.compression = compression;
        self
    }
    pub fn uncompressed(self) -> Self {
        self.compression(Compression::UNCOMPRESSED)
    }
    pub fn zstd_level(self, level: i32) -> Self {
        self.compression(Compression::ZSTD(
            parquet::basic::ZstdLevel::try_new(level).unwrap(),
        ))
    }
    pub fn append(&mut self, records: &[SpanRecord]) -> Result<(), SinkError> {
        self.0.append(records)
    }
    pub fn append_batches(&mut self, batches: &[TableBatch]) -> Result<(), SinkError> {
        self.0.append_batches(batches)
    }
    pub fn buffered(&self) -> usize {
        self.0.batches.iter().map(RecordBatch::num_rows).sum()
    }
    pub fn flush(&mut self) -> Result<usize, SinkError> {
        let (rows, files) = self.0.prepare()?;
        let writer = self.0.writer.clone();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let mut failure = None;
                    for file in files {
                        if let Err(error) = writer.persist(file).await {
                            failure = Some(error);
                        }
                    }
                    failure.map_or(Ok(rows), Err)
                })
        })
        .join()
        .unwrap()
    }
}

pub struct TestIcebergWriter {
    files: FileFixture,
    writer: Arc<IcebergWriter>,
}
impl TestIcebergWriter {
    pub async fn new(
        catalog: Arc<dyn Catalog>,
        namespace: &str,
        table: &str,
        schema_version: SchemaVersion,
        commit_interval: Duration,
    ) -> Result<Self, SinkError> {
        let cfg = IcebergConfig {
            namespace: namespace.into(),
            table: table.into(),
            schema_version,
            catalog: CatalogKind::Memory,
            catalog_uri: None,
            warehouse: String::new(),
            commit_interval,
            catalog_timeout: Duration::from_secs(2),
            commit_timeout: Duration::from_secs(2),
            recovery_interval: None,
            recovery_min_age: Duration::ZERO,
            expire_interval: None,
            expire_older_than: Duration::from_secs(86400),
            s3_path_style_access: false,
        };
        let writer = Arc::new(IcebergWriter::with_catalog(&cfg, catalog).await?);
        Ok(Self {
            files: FileFixture::new(writer.clone(), schema_version),
            writer,
        })
    }
    pub async fn from_config(cfg: &IcebergConfig) -> Result<Self, SinkError> {
        let writer = Arc::new(IcebergWriter::from_config(cfg).await?);
        Ok(Self {
            files: FileFixture::new(writer.clone(), cfg.schema_version),
            writer,
        })
    }
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.files.compression = compression;
        self
    }
    pub fn with_trace_id_bloom_filter(mut self, on: bool) -> Self {
        self.files.trace_id_bloom_filter = on;
        self
    }
    pub fn append(&mut self, records: &[SpanRecord]) -> Result<(), SinkError> {
        self.files.append(records)
    }
    pub fn append_batches(&mut self, batches: &[TableBatch]) -> Result<(), SinkError> {
        self.files.append_batches(batches)
    }
    pub fn buffered(&self) -> usize {
        self.files.batches.iter().map(RecordBatch::num_rows).sum()
    }
    pub async fn reload(&self) -> Result<Table, SinkError> {
        self.writer
            .catalog()
            .load_table(self.writer.ident())
            .await
            .map_err(|e| SinkError::Storage(e.to_string()))
    }
    pub fn catalog_for_test(&self) -> Arc<dyn Catalog> {
        self.writer.catalog()
    }
    pub fn ident(&self) -> &TableIdent {
        self.writer.ident()
    }
    pub async fn durable_flush(
        &mut self,
    ) -> Result<(usize, std::collections::HashSet<String>), SinkError> {
        let (rows, files) = self.files.prepare()?;
        let paths = files
            .iter()
            .map(|file| match file {
                EncodedFile::Iceberg(file) => file.data_file.file_path().to_string(),
                _ => unreachable!(),
            })
            .collect();
        for file in files {
            self.files.writer.persist(file).await?;
        }
        Ok((rows, paths))
    }
    pub async fn flush(&mut self) -> Result<usize, SinkError> {
        let (rows, paths) = self.durable_flush().await?;
        if paths.is_empty() {
            return Ok(0);
        }
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let table = self.reload().await?;
                let tasks: Vec<_> = table
                    .scan()
                    .build()
                    .map_err(|e| SinkError::Storage(e.to_string()))?
                    .plan_files()
                    .await
                    .map_err(|e| SinkError::Storage(e.to_string()))?
                    .try_collect()
                    .await
                    .map_err(|e| SinkError::Storage(e.to_string()))?;
                let live: std::collections::HashSet<_> = tasks
                    .into_iter()
                    .map(|t| t.data_file_path().to_string())
                    .collect();
                if paths.is_subset(&live) {
                    return Ok(rows);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| SinkError::Flush("snapshot publication timed out".into()))?
    }
}

pub async fn flush_and_publish(writer: &mut TestIcebergWriter) -> Result<usize, SinkError> {
    writer.flush().await
}

pub async fn write_uncommitted_files(
    table: &Table,
    writer: &str,
    sequence: u64,
    batches: Vec<RecordBatch>,
    compression: Compression,
) -> Result<Vec<iceberg::spec::DataFile>, SinkError> {
    let mut files = vec![];
    for (day, batches) in spurdb::writer::partition::split_by_day(&batches)? {
        let name = format!("traces-{writer}-{sequence}-{}.parquet", day);
        let file = IcebergWriter::encode_file(
            table.clone(),
            EncodeInput {
                name: &name,
                day,
                batches: &batches,
                compression,
                schema_version: SchemaVersion::V1,
                trace_id_bloom_filter: false,
            },
        )?;
        spurdb::writer::object_storage::ObjectStorage::from_file_io(table.file_io().clone())
            .write(file.data_file.file_path(), file.bytes)
            .await?;
        files.push(file.data_file);
    }
    Ok(files)
}
