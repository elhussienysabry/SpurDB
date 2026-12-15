// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! In-memory Parquet encoding, independent of the storage destination.

use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

/// Encodes batches into a complete in-memory Parquet file.
#[cfg(any(test, feature = "test-util"))]
pub fn encode(
    batches: &[RecordBatch],
    compression: Compression,
) -> Result<Vec<u8>, parquet::errors::ParquetError> {
    check_encode_fault()?;
    encode_with(batches, writer_properties(compression))
}

pub(crate) fn check_encode_fault() -> Result<(), parquet::errors::ParquetError> {
    if crate::writer::endpoint::FAULT.hits(crate::writer::diagnostics::fault::Stage::Encode) {
        return Err(parquet::errors::ParquetError::General(
            "injected encode fault (SPURDB_DEBUG_FAILURE_INJECTION)".into(),
        ));
    }
    Ok(())
}

pub fn trace_writer_properties(
    compression: Compression,
    version: crate::common::schema::SchemaVersion,
    trace_id_bloom_filter: bool,
) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_compression(compression)
        .set_dictionary_enabled(true);
    if trace_id_bloom_filter {
        // Trace IDs are effectively random, so a file's min/max bounds cannot skip a trace lookup.
        // A bloom filter gives the reader a per-row-group membership test instead.
        let trace_id = ColumnPath::from("trace_id");
        builder = builder
            .set_column_bloom_filter_enabled(trace_id.clone(), true)
            .set_column_bloom_filter_fpp(trace_id, 0.01);
    }
    builder
        .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
            crate::common::schema::VERSION_METADATA_KEY.to_string(),
            Some(version.as_str().to_string()),
        )]))
        .build()
}

pub fn encode_traces(
    batches: &[RecordBatch],
    compression: Compression,
    version: crate::common::schema::SchemaVersion,
    trace_id_bloom_filter: bool,
) -> Result<Vec<u8>, parquet::errors::ParquetError> {
    check_encode_fault()?;
    crate::common::schema::validate_batches(batches, version)
        .map_err(|error| parquet::errors::ParquetError::General(error.to_string()))?;
    encode_with(
        batches,
        trace_writer_properties(compression, version, trace_id_bloom_filter),
    )
}

/// One builder keeps encoding consistent across sinks.
#[cfg(any(test, feature = "test-util"))]
pub fn writer_properties(compression: Compression) -> WriterProperties {
    WriterProperties::builder()
        .set_compression(compression)
        .set_dictionary_enabled(true)
        .build()
}

pub fn encode_with(
    batches: &[RecordBatch],
    props: WriterProperties,
) -> Result<Vec<u8>, parquet::errors::ParquetError> {
    let schema = batches[0].schema();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.close()?;
    Ok(buf)
}

pub struct ParquetWriter {
    storage: std::sync::Arc<dyn crate::writer::storage_writer::StorageWriter>,
    /// The table's directory under the storage root.
    table_dir: String,
}

impl ParquetWriter {
    #[cfg(any(test, feature = "test-util"))]
    pub fn new(storage: std::sync::Arc<dyn crate::writer::storage_writer::StorageWriter>) -> Self {
        Self::for_table(storage, "traces")
    }

    pub fn for_table(
        storage: std::sync::Arc<dyn crate::writer::storage_writer::StorageWriter>,
        table_dir: &str,
    ) -> Self {
        Self {
            storage,
            table_dir: table_dir.to_string(),
        }
    }
}

#[async_trait::async_trait]
impl crate::writer::table_writer::TableWriter for ParquetWriter {
    fn encode(
        &self,
        input: crate::writer::table_writer::EncodeInput<'_>,
    ) -> Result<crate::writer::table_writer::EncodedFile, crate::common::error::SinkError> {
        let bytes = encode_traces(
            input.batches,
            input.compression,
            input.schema_version,
            input.trace_id_bloom_filter,
        )
        .map_err(|error| crate::common::error::SinkError::Encode(error.to_string()))?;
        Ok(crate::writer::table_writer::EncodedFile::Parquet {
            path: format!(
                "{}/{}/{}",
                self.table_dir,
                crate::writer::partition::dir(input.day),
                input.name
            ),
            bytes,
        })
    }

    async fn persist(
        &self,
        file: crate::writer::table_writer::EncodedFile,
    ) -> Result<(), crate::common::error::SinkError> {
        match file {
            crate::writer::table_writer::EncodedFile::Parquet { path, bytes } => {
                self.storage.write(&path, bytes).await
            }
            _ => Err(crate::common::error::SinkError::Storage(
                "file belongs to another table writer".into(),
            )),
        }
    }
}

#[cfg(test)]
mod zstd_level_tests {
    use super::*;
    use parquet::basic::ZstdLevel;

    #[test]
    fn production_encoder_enables_dictionary_pages() {
        use arrow::array::{ArrayRef, StringArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::sync::Arc;

        let values: ArrayRef = Arc::new(StringArray::from(vec!["repeated"; 1024]));
        let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
        let bytes = encode(&[batch], Compression::ZSTD(ZstdLevel::default())).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert!(reader
            .metadata()
            .row_group(0)
            .column(0)
            .encodings()
            .any(|e| e == parquet::basic::Encoding::RLE_DICTIONARY));
    }

    #[test]
    fn trace_id_has_a_bloom_filter_other_columns_do_not() {
        use arrow::array::{ArrayRef, StringArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::sync::Arc;

        let trace_id: ArrayRef = Arc::new(StringArray::from(vec!["t1", "t2"]));
        let span_id: ArrayRef = Arc::new(StringArray::from(vec!["s1", "s2"]));
        let batch =
            RecordBatch::try_from_iter([("trace_id", trace_id), ("span_id", span_id)]).unwrap();
        let bytes = encode_with(
            &[batch],
            trace_writer_properties(
                Compression::UNCOMPRESSED,
                crate::common::schema::SchemaVersion::V1,
                true,
            ),
        )
        .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let columns = reader.metadata().row_group(0).columns();
        let trace_id = columns
            .iter()
            .find(|c| c.column_path().string() == "trace_id")
            .expect("trace_id column");
        assert!(trace_id.bloom_filter_offset().is_some());
        assert!(trace_id.bloom_filter_length().unwrap_or_default() > 0);
        let span_id = columns
            .iter()
            .find(|c| c.column_path().string() == "span_id")
            .expect("span_id column");
        assert_eq!(span_id.bloom_filter_offset(), None);
    }

    #[test]
    fn trace_id_bloom_filter_is_off_by_default() {
        use arrow::array::{ArrayRef, StringArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::sync::Arc;

        assert!(!crate::writer::workers::WorkerConfig::default().trace_id_bloom_filter);
        let trace_id: ArrayRef = Arc::new(StringArray::from(vec!["t1", "t2"]));
        let batch = RecordBatch::try_from_iter([("trace_id", trace_id)]).unwrap();
        let bytes = encode_with(
            &[batch],
            trace_writer_properties(
                Compression::UNCOMPRESSED,
                crate::common::schema::SchemaVersion::V1,
                false,
            ),
        )
        .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(
            reader
                .metadata()
                .row_group(0)
                .column(0)
                .bloom_filter_offset(),
            None
        );
    }

    #[test]
    fn lz4_reaches_the_column_chunks() {
        use arrow::array::{ArrayRef, StringArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::sync::Arc;

        let values: ArrayRef = Arc::new(StringArray::from(vec!["lorem ipsum"; 256]));
        let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
        let bytes = encode(&[batch], Compression::LZ4_RAW).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(
            reader.metadata().row_group(0).column(0).compression(),
            Compression::LZ4_RAW
        );
    }

    #[test]
    fn the_level_actually_changes_the_output() {
        use arrow::array::StringArray;
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        // Incompressible input would encode identically at every level.
        let rows: Vec<String> = (0..4000)
            .map(|i| {
                format!(
                    "span-{i}-{}",
                    "lorem ipsum dolor sit amet ".repeat(i % 7 + 1)
                )
            })
            .collect();
        let arr = StringArray::from(rows.iter().map(|s| s.as_str()).collect::<Vec<_>>());
        let batch = RecordBatch::try_from_iter([("t", Arc::new(arr) as arrow::array::ArrayRef)])
            .expect("batch");

        let at = |lvl: i32| {
            let c = Compression::ZSTD(ZstdLevel::try_new(lvl).expect("level"));
            encode(std::slice::from_ref(&batch), c)
                .expect("encodes")
                .len()
        };
        let (fast, slow) = (at(1), at(19));
        assert_ne!(fast, slow, "level 1 and 19 produced identical bytes");
        assert!(
            slow < fast,
            "level 19 ({slow}) should beat level 1 ({fast})"
        );
    }
}
