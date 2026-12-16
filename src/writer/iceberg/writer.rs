// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Worker-thread encoding and recoverable persistence for Iceberg tables.

use crate::common::config::IcebergConfig;
use crate::common::error::SinkError;
use crate::writer::committer::Committer;
use crate::writer::iceberg::committer::{IcebergCommitRequest, IcebergCommitter};
use crate::writer::iceberg::markers::{Claim, MarkerStore};
use crate::writer::local_storage::LocalStorage;
use crate::writer::object_storage::ObjectStorage;
use crate::writer::storage_writer::StorageWriter;
use crate::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
use crate::writer::upload_limiter::UploadLimiter;
use iceberg::io::{MemoryStorage, Storage};
use iceberg::spec::{DataContentType, DataFile, PartitionKey};
use iceberg::table::Table;
use iceberg::writer::file_writer::location_generator::{
    DefaultLocationGenerator, LocationGenerator,
};
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::{Catalog, TableIdent};
use std::sync::Arc;

pub struct IcebergFile {
    pub bytes: Vec<u8>,
    pub data_file: DataFile,
    pub(crate) table: Table,
}

pub struct IcebergWriter {
    committer: Arc<
        dyn Committer<
            Table = Table,
            Catalog = dyn Catalog,
            Ident = TableIdent,
            Request = IcebergCommitRequest,
        >,
    >,
    storage: Option<Arc<dyn StorageWriter>>,
    uploads: Arc<UploadLimiter>,
}

impl IcebergWriter {
    pub async fn from_config(cfg: &IcebergConfig) -> Result<Self, SinkError> {
        Ok(Self {
            committer: Arc::new(IcebergCommitter::from_config(cfg).await?),
            storage: None,
            uploads: Arc::new(UploadLimiter::default()),
        })
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn with_catalog(
        cfg: &IcebergConfig,
        catalog: Arc<dyn Catalog>,
    ) -> Result<Self, SinkError> {
        Ok(Self {
            committer: Arc::new(IcebergCommitter::with_catalog(cfg, catalog).await?),
            storage: None,
            uploads: Arc::new(UploadLimiter::default()),
        })
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn with_storage(mut self, storage: Arc<dyn StorageWriter>) -> Self {
        self.storage = Some(storage);
        self
    }

    pub fn with_upload_limiter(mut self, uploads: Arc<UploadLimiter>) -> Self {
        self.uploads = uploads;
        self
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn table(&self) -> Table {
        self.committer.table()
    }
    #[cfg(any(test, feature = "test-util"))]
    pub fn catalog(&self) -> Arc<dyn Catalog> {
        self.committer.catalog()
    }
    #[cfg(any(test, feature = "test-util"))]
    pub fn ident(&self) -> &TableIdent {
        self.committer.ident()
    }

    pub fn encode_file(table: Table, input: EncodeInput<'_>) -> Result<IcebergFile, SinkError> {
        crate::writer::parquet::check_encode_fault()
            .map_err(|error| SinkError::Encode(error.to_string()))?;
        crate::writer::iceberg::table::validate_writer_table(&table, input.schema_version)?;
        crate::common::schema::validate_batches(input.batches, input.schema_version)
            .map_err(|error| SinkError::Encode(error.to_string()))?;
        let schema = table.metadata().current_schema().clone();
        let spec = table.metadata().default_partition_spec().clone();
        let partition = PartitionKey::new(
            (*spec).clone(),
            schema.clone(),
            crate::writer::iceberg::table::day_partition(input.day),
        );
        // `<table>/data`, unless the table's properties name another data path.
        let location = DefaultLocationGenerator::new(table.metadata()).map_err(encode_error)?;
        let path = location.generate_location(Some(&partition), input.name);
        let memory = MemoryStorage::new();
        let result = futures::executor::block_on(async {
            let output = memory.new_output(&path)?;
            let builder = ParquetWriterBuilder::new_with_match_mode(
                crate::writer::parquet::trace_writer_properties(
                    input.compression,
                    input.schema_version,
                    input.trace_id_bloom_filter,
                ),
                schema,
                iceberg::arrow::FieldMatchMode::Name,
            );
            let mut writer = builder.build(output).await?;
            let arrow_schema =
                crate::writer::iceberg::table::table_arrow_schema(input.schema_version).map_err(
                    |error| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, error.to_string()),
                )?;
            for batch in input.batches {
                let batch =
                    crate::writer::iceberg::table::project_to_table_schema(batch, &arrow_schema)
                        .map_err(|error| {
                            iceberg::Error::new(iceberg::ErrorKind::DataInvalid, error.to_string())
                        })?;
                writer.write(&batch).await?;
            }
            let mut files = writer.close().await?;
            if files.len() != 1 {
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "one physical file expected per worker partition",
                ));
            }
            let mut file = files.remove(0);
            file.content(DataContentType::Data);
            file.partition(partition.data().clone());
            file.partition_spec_id(partition.spec().spec_id());
            let data_file = file.build().map_err(|error| {
                iceberg::Error::new(iceberg::ErrorKind::DataInvalid, error.to_string())
            })?;
            let bytes = memory.read(&path).await?;
            memory.delete(&path).await?;
            Ok::<_, iceberg::Error>((data_file, Vec::<u8>::from(bytes)))
        })
        .map_err(encode_error)?;
        Ok(IcebergFile {
            data_file: result.0,
            bytes: result.1,
            table,
        })
    }

    async fn write_path(&self, table: &Table, path: &str, bytes: Vec<u8>) -> Result<(), SinkError> {
        if let Some(storage) = &self.storage {
            return storage.write(path, bytes).await;
        }
        if let Some(path) = crate::common::config::local_path(path) {
            LocalStorage::new("").write(&path, bytes).await
        } else {
            ObjectStorage::from_file_io(table.file_io().clone())
                .with_upload_limiter(self.uploads.clone())
                .write(path, bytes)
                .await
        }
    }
}

#[async_trait::async_trait]
impl TableWriter for IcebergWriter {
    fn encode(&self, input: EncodeInput<'_>) -> Result<EncodedFile, SinkError> {
        Self::encode_file(self.committer.table(), input)
            .map(|file| EncodedFile::Iceberg(Box::new(file)))
    }

    async fn persist(&self, file: EncodedFile) -> Result<(), SinkError> {
        let EncodedFile::Iceberg(file) = file else {
            return Err(SinkError::Storage(
                "file belongs to another table writer".into(),
            ));
        };
        let IcebergFile {
            bytes,
            data_file,
            table,
        } = *file;
        let claim = Claim::new(vec![data_file.file_path().to_string()]);
        let (marker, body) =
            crate::writer::iceberg::markers::prepare_marker(table.metadata(), &data_file)?;
        self.write_path(&table, &marker.path, body).await?;
        self.write_path(&table, data_file.file_path(), bytes)
            .await?;
        let marker_store = MarkerStore::new(table.file_io().clone(), table.metadata().location());
        self.committer
            .register(IcebergCommitRequest {
                files: vec![data_file],
                markers: vec![marker],
                marker_store,
                claim,
            })
            .await
    }
}

fn encode_error(error: iceberg::Error) -> SinkError {
    SinkError::Encode(error.to_string())
}
