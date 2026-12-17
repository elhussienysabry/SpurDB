// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::error::SinkError;
use crate::common::schema::SchemaVersion;
use arrow::record_batch::RecordBatch;
use chrono::NaiveDate;
use parquet::basic::Compression;

pub struct EncodeInput<'a> {
    pub name: &'a str,
    pub day: NaiveDate,
    pub batches: &'a [RecordBatch],
    pub compression: Compression,
    pub schema_version: SchemaVersion,
    pub trace_id_bloom_filter: bool,
}

pub enum EncodedFile {
    Parquet { path: String, bytes: Vec<u8> },
    Iceberg(Box<crate::writer::iceberg::IcebergFile>),
}

impl EncodedFile {
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Parquet { bytes, .. } => bytes.len(),
            Self::Iceberg(file) => file.bytes.len(),
        }
    }
}

#[async_trait::async_trait]
pub trait TableWriter: Send + Sync {
    fn encode(&self, input: EncodeInput<'_>) -> Result<EncodedFile, SinkError>;
    async fn persist(&self, file: EncodedFile) -> Result<(), SinkError>;
}
