// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

mod support;

use std::sync::Arc;

use arrow::array::new_null_array;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::basic::Compression;
use spurdb::common::schema::{arrow_schema, col, SchemaVersion};
use spurdb::writer::arrow_batch::TableBatch;
use spurdb::writer::sink::Table;

fn batch() -> RecordBatch {
    let schema = arrow_schema(SchemaVersion::V1);
    let columns = schema
        .fields()
        .iter()
        .map(|field| new_null_array(field.data_type(), 1))
        .collect::<Vec<_>>();
    let mut columns = columns;
    columns[col::START_TIME] = Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![1_000]));
    RecordBatch::try_new(schema, columns).unwrap()
}

fn changed_field(batch: &RecordBatch, index: usize, field: Field) -> RecordBatch {
    let mut fields = batch.schema().fields().to_vec();
    let mut columns = batch.columns().to_vec();
    columns[index] = if !field.is_nullable() {
        Arc::new(arrow::array::StringArray::from(vec!["p"]))
    } else {
        new_null_array(field.data_type(), batch.num_rows())
    };
    fields[index] = Arc::new(field);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn invalid_batches() -> Vec<(&'static str, RecordBatch)> {
    let batch = batch();
    let mut order = (0..batch.num_columns()).collect::<Vec<_>>();
    order.swap(0, 1);
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("extra", DataType::Utf8, true)));
    let mut columns = batch.columns().to_vec();
    columns.push(new_null_array(&DataType::Utf8, 1));
    let extra = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", DataType::Int64, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    vec![
        (
            "missing",
            batch
                .project(&(1..batch.num_columns()).collect::<Vec<_>>())
                .unwrap(),
        ),
        ("extra", extra),
        ("order", batch.project(&order).unwrap()),
        (
            "name",
            changed_field(&batch, 0, Field::new("wrong_name", DataType::Utf8, true)),
        ),
        (
            "type",
            changed_field(
                &batch,
                col::EVENT_BYTES,
                Field::new("event_bytes", DataType::Utf8, true),
            ),
        ),
        (
            "nullability",
            changed_field(&batch, 0, Field::new("trace_id", DataType::Utf8, false)),
        ),
        (
            "timestamp",
            changed_field(
                &batch,
                col::WRITTEN_AT,
                Field::new(
                    "written_at",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    true,
                ),
            ),
        ),
        (
            "list",
            changed_field(
                &batch,
                col::TAGS,
                Field::new(
                    "tags",
                    DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                    true,
                ),
            ),
        ),
        (
            "map",
            changed_field(&batch, col::METADATA, Field::new("metadata", map, true)),
        ),
    ]
}

#[test]
fn trace_encoder_rejects_schema_drift_in_every_batch() {
    let valid = batch();
    for (name, invalid) in invalid_batches() {
        let error = spurdb::writer::parquet::encode_traces(
            &[valid.clone(), invalid],
            Compression::UNCOMPRESSED,
            SchemaVersion::V1,
            false,
        )
        .expect_err(name);
        assert!(
            error.to_string().contains("V1 trace schema"),
            "{name}: {error}"
        );
    }
    assert!(spurdb::writer::parquet::encode_traces(
        &[valid],
        Compression::UNCOMPRESSED,
        SchemaVersion::V1,
        false
    )
    .is_ok());
}

#[tokio::test]
async fn invalid_schemas_create_no_local_files_or_object_uploads() {
    use futures::StreamExt;
    use object_store::ObjectStore;
    for (name, invalid) in invalid_batches() {
        let dir = std::env::temp_dir().join(format!("spurdb-schema-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut local = support::TestParquetWriter::new(&dir);
        let store = Arc::new(object_store::memory::InMemory::new());
        let mut object = support::TestParquetWriter::with_storage(Arc::new(
            spurdb::writer::object_storage::ObjectStorage::with_store(
                store.clone(),
                object_store::path::Path::from("traces"),
            ),
        ));
        let batches = [TableBatch {
            table: Table::Traces,
            batch: invalid,
        }];
        local.append_batches(&batches).unwrap();
        object.append_batches(&batches).unwrap();
        assert!(local.flush().is_err(), "{name}");
        let result = tokio::task::spawn_blocking(move || object.flush())
            .await
            .unwrap();
        assert!(result.is_err(), "{name}");
        assert!(
            !dir.exists(),
            "{name}: no file or directory should be created"
        );
        assert!(
            store.list(None).collect::<Vec<_>>().await.is_empty(),
            "{name}: no object should be uploaded"
        );
    }
}

#[tokio::test]
async fn iceberg_validates_all_batches_before_creating_data_files() {
    use spurdb::common::catalog::{ensure_namespace, memory_catalog};
    use support::TestIcebergWriter;
    let dir = std::env::temp_dir().join(format!("spurdb-iceberg-schema-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .unwrap();
    ensure_namespace(catalog.as_ref(), "test").await.unwrap();
    let sink = TestIcebergWriter::new(
        catalog,
        "test",
        "traces",
        SchemaVersion::V1,
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let table = sink.reload().await.unwrap();
    for (name, invalid) in invalid_batches() {
        let error = support::write_uncommitted_files(
            &table,
            "test",
            0,
            vec![batch(), invalid],
            Compression::UNCOMPRESSED,
        )
        .await
        .expect_err(name);
        assert!(
            error.to_string().contains("V1 trace schema"),
            "{name}: {error}"
        );
    }
    assert!(!dir.join("test/traces/start_time_day=1970-01-01").exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn existing_iceberg_partition_must_match_v1() {
    use iceberg::{NamespaceIdent, TableCreation};
    use spurdb::common::catalog::{ensure_namespace, memory_catalog};
    use spurdb::writer::iceberg::table::iceberg_schema_pub;
    use support::TestIcebergWriter;
    let dir = std::env::temp_dir().join(format!("spurdb-partition-schema-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .unwrap();
    ensure_namespace(catalog.as_ref(), "test").await.unwrap();
    for case in ["unpartitioned", "hour", "written_at"] {
        let schema = iceberg_schema_pub().unwrap();
        let mut creation = TableCreation::builder()
            .name(case.into())
            .schema(schema.clone())
            .properties(std::collections::HashMap::from([
                ("spurdb.table-version".into(), "3".into()),
                (
                    spurdb::common::schema::VERSION_METADATA_KEY.into(),
                    "V1".into(),
                ),
            ]))
            .build();
        if case != "unpartitioned" {
            let source = if case == "written_at" {
                "written_at"
            } else {
                "start_time"
            };
            let transform = if case == "hour" {
                iceberg::spec::Transform::Hour
            } else {
                iceberg::spec::Transform::Day
            };
            let spec = iceberg::spec::UnboundPartitionSpec::builder()
                .with_spec_id(0)
                .add_partition_field(
                    schema.field_by_name(source).unwrap().id,
                    "start_time_day",
                    transform,
                )
                .unwrap()
                .build();
            creation.partition_spec = Some(spec);
        }
        catalog
            .create_table(&NamespaceIdent::new("test".into()), creation)
            .await
            .unwrap();
        let error = TestIcebergWriter::new(
            catalog.clone(),
            "test",
            case,
            SchemaVersion::V1,
            std::time::Duration::ZERO,
        )
        .await
        .err()
        .expect("invalid partition rejected");
        assert!(
            error
                .to_string()
                .contains("partition must be day(start_time)"),
            "{case}: {error}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn nested_field_labels_and_catalog_metadata_do_not_change_logical_types() {
    let batch = batch();
    let element = Field::new("element", DataType::Utf8, true).with_metadata(
        std::collections::HashMap::from([("PARQUET:field_id".into(), "40".into())]),
    );
    let tags = Field::new("tags", DataType::List(Arc::new(element)), true);
    let batch = changed_field(&batch, col::TAGS, tags);
    spurdb::common::schema::validate_arrow_schema(batch.schema().as_ref(), SchemaVersion::V1)
        .unwrap();
}
