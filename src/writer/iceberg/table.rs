// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Trace-table creation, schema validation and partition metadata.

use crate::common::error::SinkError;
use crate::common::schema::{check_schema_version, Kind};
use arrow::record_batch::RecordBatch;
use iceberg::spec::{
    NestedField, PartitionSpec, PrimitiveType, Schema, Transform, Type, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use std::sync::Arc;

pub(crate) async fn open_table(
    catalog: &dyn Catalog,
    namespace: &str,
    table: &str,
    schema_version: crate::common::schema::SchemaVersion,
    // For a new table; `None` leaves the location to the catalog.
    location: Option<String>,
) -> Result<(TableIdent, Table), SinkError> {
    let ident = TableIdent::new(
        NamespaceIdent::new(namespace.to_string()),
        table.to_string(),
    );

    let table = if catalog
        .table_exists(&ident)
        .await
        .map_err(|e| SinkError::Storage(format!("table_exists {ident:?}: {e}")))?
    {
        let existing = catalog
            .load_table(&ident)
            .await
            .map_err(|e| SinkError::Storage(format!("load_table {ident:?}: {e}")))?;
        // Drift is fatal, not auto-evolved.
        validate_writer_table(&existing, schema_version)?;
        crate::common::catalog::check_table_location(&existing, location.as_deref())?;
        existing
    } else {
        let schema = iceberg_schema_for(schema_version)?;
        let spec = partition_spec(&schema)?;
        let creation = TableCreation::builder()
            .name(table.to_string())
            .location_opt(location)
            .schema(schema)
            .partition_spec(spec)
            .properties([
                (TABLE_VERSION_PROP.to_string(), TABLE_VERSION.to_string()),
                (
                    crate::common::schema::VERSION_METADATA_KEY.to_string(),
                    schema_version.as_str().to_string(),
                ),
            ])
            .build();
        catalog
            .create_table(ident.namespace(), creation)
            .await
            .map_err(|e| SinkError::Storage(format!("create_table {ident:?}: {e}")))?
    };

    Ok((ident, table))
}

/// Matches the table schema: time columns are UTC `timestamptz` values.
pub(crate) fn table_arrow_schema(
    schema_version: crate::common::schema::SchemaVersion,
) -> Result<arrow::datatypes::SchemaRef, SinkError> {
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};

    let fields: Vec<Field> = schema_version
        .columns()
        .iter()
        .map(|(name, kind)| {
            let dt = if crate::writer::arrow_batch::is_time_column(name) {
                DataType::Timestamp(
                    TimeUnit::Microsecond,
                    Some(iceberg::arrow::UTC_TIME_ZONE.into()),
                )
            } else {
                match kind {
                    Kind::Bool => DataType::Boolean,
                    Kind::I64 => DataType::Int64,
                    Kind::Str | Kind::JsonMap => DataType::Utf8,
                    Kind::StrMap => crate::common::schema::metadata_type(),
                    Kind::StrList => DataType::List(Arc::new(Field::new(
                        "element",
                        DataType::Utf8,
                        // `arrow_batch`'s ListBuilder has nullable elements.
                        true,
                    ))),
                }
            };
            Field::new(*name, dt, true)
        })
        .collect();

    Ok(Arc::new(ArrowSchema::new(fields)))
}

pub(crate) fn project_to_table_schema(
    batch: &RecordBatch,
    target: &arrow::datatypes::SchemaRef,
) -> Result<RecordBatch, SinkError> {
    let columns = batch
        .columns()
        .iter()
        .zip(target.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                Ok(Arc::clone(column))
            } else {
                // Iceberg names the list child `element`; Arrow's builder uses `item`.
                arrow::compute::cast(column.as_ref(), field.data_type())
                    .map_err(|error| SinkError::Encode(error.to_string()))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(target), columns)
        .map_err(|error| SinkError::Encode(error.to_string()))
}

#[cfg(any(test, feature = "test-util"))]
pub fn iceberg_schema_pub() -> Result<Schema, SinkError> {
    iceberg_schema()
}

#[cfg(any(test, feature = "test-util"))]
fn iceberg_schema() -> Result<Schema, SinkError> {
    iceberg_schema_for(crate::common::schema::SchemaVersion::V1)
}

fn iceberg_schema_for(
    schema_version: crate::common::schema::SchemaVersion,
) -> Result<Schema, SinkError> {
    let fields = schema_version
        .columns()
        .iter()
        .enumerate()
        .map(|(i, (name, kind))| {
            let id = i as i32 + 1;
            Arc::new(NestedField::optional(
                id,
                *name,
                iceberg_type(name, *kind, id),
            ))
        })
        .collect::<Vec<_>>();

    Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .map_err(|e| SinkError::Encode(format!("build iceberg schema: {e}")))
}

const ELEMENT_ID_BASE: i32 = 1000;

/// Must match the types `arrow_batch` builds, with time columns as UTC instants.
fn iceberg_type(name: &str, kind: Kind, id: i32) -> Type {
    if crate::writer::arrow_batch::is_time_column(name) {
        return Type::Primitive(PrimitiveType::Timestamptz);
    }
    match kind {
        Kind::Bool => Type::Primitive(PrimitiveType::Boolean),
        Kind::I64 => Type::Primitive(PrimitiveType::Long),
        Kind::Str | Kind::JsonMap => Type::Primitive(PrimitiveType::String),
        Kind::StrMap => Type::Map(iceberg::spec::MapType::optional(
            2000 + id,
            Type::Primitive(PrimitiveType::String),
            3000 + id,
            Type::Primitive(PrimitiveType::String),
        )),
        Kind::StrList => Type::List(iceberg::spec::ListType::new(Arc::new(
            NestedField::list_element(
                ELEMENT_ID_BASE + id,
                Type::Primitive(PrimitiveType::String),
                false,
            ),
        ))),
    }
}

pub fn partition_spec(schema: &Schema) -> Result<UnboundPartitionSpec, SinkError> {
    PartitionSpec::builder(schema.clone())
        .add_partition_field("start_time", "start_time_day", Transform::Day)
        .and_then(|builder| builder.build())
        .map(PartitionSpec::into_unbound)
        .map_err(|e| SinkError::Storage(format!("partition spec: {e}")))
}

pub(crate) fn day_partition(day: chrono::NaiveDate) -> iceberg::spec::Struct {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch");
    let days = (day - epoch).num_days() as i32;
    iceberg::spec::Struct::from_iter([Some(iceberg::spec::Literal::date(days))])
}

pub const TABLE_VERSION_PROP: &str = "spurdb.table-version";
/// Physical table compatibility marker, independent of the trace schema version.
/// V3 stores time columns as `timestamptz` rather than naive `timestamp`.
pub const TABLE_VERSION: &str = "3";

/// Refuses a table this build did not create.
pub(crate) fn check_table_version(table: &Table) -> Result<(), SinkError> {
    check_schema_version(table, crate::common::schema::SchemaVersion::V1)?;
    let found = table.metadata().properties().get(TABLE_VERSION_PROP);
    if found.map(String::as_str) == Some(TABLE_VERSION) {
        return Ok(());
    }
    Err(SinkError::Storage(format!(
        "table {} has {TABLE_VERSION_PROP}={}, this build needs {TABLE_VERSION}; use a new table name",
        table.identifier(),
        found.map_or("<unset>", String::as_str)
    )))
}

fn check_schema_matches(
    current: &Schema,
    schema_version: crate::common::schema::SchemaVersion,
) -> Result<(), SinkError> {
    let have: std::collections::BTreeSet<&str> = current
        .as_struct()
        .fields()
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    let want: std::collections::BTreeSet<&str> =
        schema_version.columns().iter().map(|(n, _)| *n).collect();

    if have == want {
        let expected = iceberg_schema_for(schema_version)?;
        if current.as_struct().fields().len() != expected.as_struct().fields().len() {
            return Err(SinkError::Storage(format!(
                "{} iceberg schema has an invalid column count",
                schema_version.as_str()
            )));
        }
        for (index, (actual, expected)) in current
            .as_struct()
            .fields()
            .iter()
            .zip(expected.as_struct().fields())
            .enumerate()
        {
            if actual.name != expected.name
                || actual.required != expected.required
                || !iceberg_type_matches(&actual.field_type, &expected.field_type)
            {
                return Err(SinkError::Storage(format!(
                    "{} iceberg schema column {index}: expected {expected:?}, got {actual:?}",
                    schema_version.as_str()
                )));
            }
        }
        return Ok(());
    }
    let missing: Vec<&str> = want.difference(&have).copied().collect();
    let extra: Vec<&str> = have.difference(&want).copied().collect();
    Err(SinkError::Storage(format!(
        "iceberg table schema does not match the pinned schema; \
         missing {missing:?}, unexpected {extra:?}. \
         Evolve the table deliberately rather than on the write path."
    )))
}

fn iceberg_type_matches(actual: &Type, expected: &Type) -> bool {
    match (actual, expected) {
        (Type::Primitive(actual), Type::Primitive(expected)) => actual == expected,
        (Type::List(actual), Type::List(expected)) => {
            actual.element_field.required == expected.element_field.required
                && iceberg_type_matches(
                    &actual.element_field.field_type,
                    &expected.element_field.field_type,
                )
        }
        (Type::Map(actual), Type::Map(expected)) => {
            actual.key_field.required == expected.key_field.required
                && actual.value_field.required == expected.value_field.required
                && iceberg_type_matches(
                    &actual.key_field.field_type,
                    &expected.key_field.field_type,
                )
                && iceberg_type_matches(
                    &actual.value_field.field_type,
                    &expected.value_field.field_type,
                )
        }
        _ => false,
    }
}

pub(crate) fn validate_writer_table(
    table: &Table,
    version: crate::common::schema::SchemaVersion,
) -> Result<(), SinkError> {
    check_table_version(table)?;
    check_schema_matches(table.metadata().current_schema(), version)?;
    let schema = table.metadata().current_schema();
    let start_time_id = schema
        .field_by_name("start_time")
        .expect("validated schema")
        .id;
    let fields = table.metadata().default_partition_spec().fields();
    if fields.len() != 1
        || fields[0].source_id != start_time_id
        || fields[0].name != "start_time_day"
        || fields[0].transform != Transform::Day
    {
        return Err(SinkError::Storage(format!(
            "{} iceberg partition must be day(start_time) named start_time_day",
            version.as_str()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("spurdb-{name}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    async fn catalog_in(dir: &std::path::Path) -> std::sync::Arc<dyn Catalog> {
        let catalog = crate::common::catalog::memory_catalog(&format!("file://{}", dir.display()))
            .await
            .unwrap();
        crate::common::catalog::ensure_namespace(catalog.as_ref(), "db")
            .await
            .unwrap();
        catalog
    }

    async fn open(catalog: &dyn Catalog, location: &str) -> Result<Table, SinkError> {
        let v1 = crate::common::schema::SchemaVersion::V1;
        open_table(catalog, "db", "t", v1, Some(location.to_string()))
            .await
            .map(|(_, table)| table)
    }

    #[tokio::test]
    async fn s3_path_style_access_reaches_the_file_io_properties() {
        use crate::common::config::{CatalogKind, IcebergConfig};
        async fn props(name: &str, on: bool) -> std::collections::HashMap<String, String> {
            let dir = scratch(name);
            let cfg = IcebergConfig {
                schema_version: crate::common::schema::SchemaVersion::V1,
                namespace: "test".into(),
                table: "traces".into(),
                catalog: CatalogKind::Memory,
                catalog_uri: None,
                warehouse: format!("file://{}", dir.display()),
                commit_interval: std::time::Duration::ZERO,
                expire_interval: None,
                expire_older_than: std::time::Duration::from_secs(86400),
                recovery_interval: None,
                recovery_min_age: std::time::Duration::ZERO,
                catalog_timeout: std::time::Duration::from_secs(2),
                commit_timeout: std::time::Duration::from_secs(2),
                s3_path_style_access: on,
            };
            let catalog = crate::common::catalog::catalog_from_config(&cfg)
                .await
                .unwrap();
            crate::common::catalog::ensure_namespace(catalog.as_ref(), "test")
                .await
                .unwrap();
            let (_, table) = open_table(
                catalog.as_ref(),
                "test",
                "traces",
                cfg.schema_version,
                cfg.table_location(),
            )
            .await
            .unwrap();
            let props = table.file_io().config().props().clone();
            drop(table);
            drop(catalog);
            std::fs::remove_dir_all(&dir).ok();
            props
        }
        let on = props("path-style-on", true).await;
        assert_eq!(
            on.get(iceberg::io::S3_PATH_STYLE_ACCESS)
                .map(String::as_str),
            Some("true")
        );
        let off = props("path-style-off", false).await;
        assert!(!off.contains_key(iceberg::io::S3_PATH_STYLE_ACCESS));
    }

    #[tokio::test]
    async fn reopening_a_table_at_another_storage_path_is_refused() {
        let dir = scratch("location-mismatch");
        let catalog = catalog_in(&dir).await;
        let first = format!("file://{}/a/db/traces/t", dir.display());
        let second = format!("file://{}/b/db/traces/t", dir.display());

        let created = open(catalog.as_ref(), &first).await.unwrap();
        assert_eq!(created.metadata().location(), first);

        let err = open(catalog.as_ref(), &second)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains(&first) && err.contains(&second), "{err}");
        assert!(err.contains("--storage-path"), "{err}");
    }

    #[tokio::test]
    async fn reopening_a_table_at_the_same_storage_path_succeeds() {
        let dir = scratch("location-match");
        let catalog = catalog_in(&dir).await;
        let location = format!("file://{}/a/db/traces/t", dir.display());

        open(catalog.as_ref(), &location).await.unwrap();
        let reopened = open(catalog.as_ref(), &format!("{location}/"))
            .await
            .unwrap();
        assert_eq!(reopened.metadata().location(), location);
    }

    #[test]
    fn create_table_partition_spec_serializes_spec_id() {
        let schema = iceberg_schema().unwrap();
        let start_time_id = schema.field_by_name("start_time").unwrap().id;
        let json = serde_json::to_value(partition_spec(&schema).unwrap()).unwrap();
        assert_eq!(json["spec-id"], 0, "{json}");
        assert_eq!(json["fields"][0]["source-id"], start_time_id, "{json}");
        assert_eq!(json["fields"][0]["name"], "start_time_day", "{json}");
    }

    #[test]
    fn every_pinned_column_maps_to_a_field() {
        let schema = iceberg_schema().expect("schema builds");
        let fields = schema.as_struct().fields();
        assert_eq!(
            fields.len(),
            crate::common::schema::v1().len(),
            "every pinned column needs a field"
        );
        for (i, (name, _)) in crate::common::schema::v1().iter().enumerate() {
            assert_eq!(&fields[i].name, name, "field {i} should be {name}");
        }
    }

    #[test]
    fn time_columns_are_timestamptz_not_longs() {
        let schema = iceberg_schema().expect("schema builds");
        for f in schema.as_struct().fields() {
            let is_time = crate::writer::arrow_batch::is_time_column(&f.name);
            let typed_as_timestamp =
                matches!(&*f.field_type, Type::Primitive(PrimitiveType::Timestamptz));
            assert_eq!(
                is_time, typed_as_timestamp,
                "{}: arrow says time={is_time}, iceberg says timestamptz={typed_as_timestamp}",
                f.name
            );
        }
    }

    #[test]
    fn schema_drift_is_reported_with_the_difference() {
        let short = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "trace_id",
                Type::Primitive(PrimitiveType::String),
            ))])
            .build()
            .expect("builds");

        let err = check_schema_matches(&short, crate::common::schema::SchemaVersion::V1)
            .expect_err("a 1-column table must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("span_id"),
            "should name what is missing: {msg}"
        );
    }

    #[test]
    fn existing_table_types_order_and_nullability_must_match_v1() {
        let schema = iceberg_schema().unwrap();
        for case in ["type", "order", "required", "map", "timestamp"] {
            let mut fields = schema.as_struct().fields().to_vec();
            match case {
                "timestamp" => {
                    fields[3] = Arc::new(NestedField::optional(
                        4,
                        "start_time",
                        Type::Primitive(PrimitiveType::Timestamp),
                    ))
                }
                "type" => {
                    fields[0] = Arc::new(NestedField::optional(
                        1,
                        "trace_id",
                        Type::Primitive(PrimitiveType::Long),
                    ))
                }
                "order" => fields.swap(0, 1),
                "required" => {
                    fields[0] = Arc::new(NestedField::required(
                        1,
                        "trace_id",
                        Type::Primitive(PrimitiveType::String),
                    ))
                }
                "map" => {
                    fields[37] = Arc::new(NestedField::optional(
                        38,
                        "metadata",
                        Type::Map(iceberg::spec::MapType::optional(
                            2038,
                            Type::Primitive(PrimitiveType::String),
                            3038,
                            Type::Primitive(PrimitiveType::Long),
                        )),
                    ))
                }
                _ => unreachable!(),
            }
            let invalid = Schema::builder()
                .with_schema_id(0)
                .with_fields(fields)
                .build()
                .unwrap();
            let error = check_schema_matches(&invalid, crate::common::schema::SchemaVersion::V1)
                .expect_err(case);
            assert!(
                error.to_string().contains("V1 iceberg schema"),
                "{case}: {error}"
            );
        }
    }

    #[test]
    fn the_generated_schema_passes_its_own_check() {
        let schema = iceberg_schema().expect("schema builds");
        check_schema_matches(&schema, crate::common::schema::SchemaVersion::V1)
            .expect("a table we created must be accepted");
    }
}
