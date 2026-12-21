// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! [`TestIcebergWriter`] against an in-process `MemoryCatalog` over a temp dir.

use std::collections::HashMap;
use std::sync::Arc;

use futures::TryStreamExt;
use spurdb::common::catalog::{ensure_namespace, memory_catalog};
use spurdb::writer::convert::convert;
use spurdb::writer::otlp::{AnyValue, Span};
use support::TestIcebergWriter;

mod support;
use support::flush_and_publish;

const NS: &str = "spurdb";
const TABLE: &str = "traces";
const NO_WAIT: std::time::Duration = std::time::Duration::ZERO;
/// Markers these tests write are fresh; the age guard has its own test.
const ADOPT_ANY_AGE: std::time::Duration = std::time::Duration::ZERO;

fn span(span_id: &str, model: &str) -> Span {
    span_at(span_id, model, 1_770_757_802_596_000_000)
}

fn span_at(span_id: &str, model: &str, start_nanos: u64) -> Span {
    let attrs: Vec<(&str, AnyValue)> = vec![
        ("trace.observation.type", AnyValue::Str("generation".into())),
        ("gen_ai.request.model", AnyValue::Str(model.into())),
        ("trace.observation.input", AnyValue::Str("hello".into())),
        (
            "trace.observation.metadata.region",
            AnyValue::Str("us-west".into()),
        ),
    ];
    Span {
        trace_id: "t1".into(),
        span_id: span_id.into(),
        name: "llm-call".into(),
        start_time_unix_nano: start_nanos,
        end_time_unix_nano: start_nanos + 1_200_000_000,
        attributes: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        resource_attributes: std::sync::Arc::new(Default::default()),
        ..Default::default()
    }
}

fn records(ids: &[&str]) -> Vec<spurdb::writer::sink::SpanRecord> {
    let mut out = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        let c = convert(&span(id, "gpt-4o"), 1_000 + i as i64);
        out.push(c.record);
    }
    out
}

fn records_at(ids: &[&str], start_nanos: u64) -> Vec<spurdb::writer::sink::SpanRecord> {
    let mut out = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        let c = convert(&span_at(id, "gpt-4o", start_nanos), 1_000 + i as i64);
        out.push(c.record);
    }
    out
}

fn tempdir(tag: &str) -> std::path::PathBuf {
    // Per-pid: CARGO_TARGET_DIR is shared across worktrees.
    let d = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("iceberg-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("create temp dir");
    d
}

async fn sink(tag: &str) -> TestIcebergWriter {
    let dir = tempdir(tag);
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    TestIcebergWriter::new(
        catalog,
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink")
}

async fn read_all(sink: &TestIcebergWriter) -> Vec<arrow::record_batch::RecordBatch> {
    let table = sink.reload().await.expect("reload");
    let stream = table
        .scan()
        .build()
        .expect("scan builds")
        .to_arrow()
        .await
        .expect("scan runs");
    stream.try_collect().await.expect("collect")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_created_table_is_day_partitioned_under_spec_id_0() {
    let sink = sink("spec-id").await;
    let table = sink.reload().await.expect("reload");
    let meta = table.metadata();
    assert_eq!(meta.default_partition_spec_id(), 0);
    let fields = meta.default_partition_spec().fields();
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].name, "start_time_day");
    assert_eq!(fields[0].transform, iceberg::spec::Transform::Day);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_lands_a_snapshot_that_reads_back() {
    let mut sink = sink("readback").await;

    let recs = records(&["s1", "s2", "s3"]);
    sink.append(&recs).expect("append");
    let written = flush_and_publish(&mut sink).await.expect("flush");
    assert_eq!(written, 3, "flush should report the rows it wrote");

    let batches = read_all(&sink).await;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 3, "the committed snapshot must hold all three rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn data_files_live_in_the_tables_data_folder() {
    let mut sink = sink("traces-path").await;
    sink.append(&records(&["s1", "s2"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");
    let table = sink.reload().await.expect("reload");
    let location = table.metadata().location().trim_end_matches('/');
    assert!(location.ends_with("/traces"), "{location}");
    let files = live_data_files(&table).await;
    assert_eq!(files.len(), 1);
    let path = files[0].file_path();
    assert!(
        path.starts_with(&format!("{location}/data/start_time_day=2026-02-10/")),
        "{path}"
    );
    assert_eq!(
        read_all(&sink)
            .await
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        2
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_iceberg_data_locations_are_respected() {
    let sink = sink("custom-data-path").await;
    let table = sink.reload().await.expect("reload");
    for property in ["write.data.path", "write.folder-storage.path"] {
        let location = format!("{}/custom-{property}", table.metadata().location());
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_properties(HashMap::from([(property.to_string(), location.clone())]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let configured = iceberg::table::Table::builder()
            .identifier(table.identifier().clone())
            .file_io(table.file_io().clone())
            .metadata(metadata)
            .runtime(iceberg::Runtime::current())
            .build()
            .unwrap();
        let batches = spurdb::writer::arrow_batch::build(&records(&["s1"]))
            .unwrap()
            .into_iter()
            .map(|b| b.batch)
            .collect();
        let files = support::write_uncommitted_files(
            &configured,
            "test",
            0,
            batches,
            parquet::basic::Compression::UNCOMPRESSED,
        )
        .await
        .unwrap();
        assert_eq!(files.len(), 1);
        assert!(files[0]
            .file_path()
            .starts_with(&format!("{location}/start_time_day=2026-02-10/")));
    }
}

/// Asserted on the file's own column-chunk metadata.
#[tokio::test(flavor = "multi_thread")]
async fn the_configured_codec_reaches_the_data_file() {
    let mut sink = sink("codec")
        .await
        .with_compression(parquet::basic::Compression::LZ4_RAW);
    sink.append(&records(&["s1", "s2"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    let table = sink.reload().await.expect("reload");
    let files = live_data_files(&table).await;
    assert_eq!(files.len(), 1, "one flush, one data file");
    let path = files[0]
        .file_path()
        .strip_prefix("file://")
        .unwrap_or(files[0].file_path());
    let file = std::fs::File::open(path).expect("open data file");
    let meta = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .expect("parquet footer")
        .metadata()
        .clone();
    assert_eq!(
        meta.row_group(0).column(0).compression(),
        parquet::basic::Compression::LZ4_RAW,
        "the sink's codec must be the one in the file"
    );
}

/// The trace ID bloom filter survives the Iceberg writer's own Parquet builder.
#[tokio::test(flavor = "multi_thread")]
async fn the_data_file_carries_a_trace_id_bloom_filter() {
    let mut sink = sink("bloom").await.with_trace_id_bloom_filter(true);
    sink.append(&records(&["s1", "s2"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    let table = sink.reload().await.expect("reload");
    let files = live_data_files(&table).await;
    assert_eq!(files.len(), 1, "one flush, one data file");
    let path = files[0]
        .file_path()
        .strip_prefix("file://")
        .unwrap_or(files[0].file_path());
    let file = std::fs::File::open(path).expect("open data file");
    let metadata = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .expect("parquet footer")
        .metadata()
        .clone();
    let trace_id = metadata
        .row_group(0)
        .columns()
        .iter()
        .find(|column| column.column_path().string() == "trace_id")
        .expect("trace_id column");
    assert!(
        trace_id.bloom_filter_offset().is_some(),
        "an Iceberg data file must let readers skip row groups for a trace lookup"
    );
}

/// Iceberg rejects an empty `fast_append`.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_flush_commits_nothing() {
    let mut sink = sink("empty").await;

    assert_eq!(
        flush_and_publish(&mut sink)
            .await
            .expect("empty flush is not an error"),
        0
    );

    let batches = read_all(&sink).await;
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        0,
        "an idle flush must leave the table empty, not commit an empty snapshot"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn successive_flushes_accumulate() {
    let mut sink = sink("accumulate").await;

    sink.append(&records(&["s1"])).expect("append 1");
    flush_and_publish(&mut sink).await.expect("flush 1");
    sink.append(&records(&["s2", "s3"])).expect("append 2");
    flush_and_publish(&mut sink).await.expect("flush 2");

    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 3, "the second commit must not drop the first's rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn values_survive_the_round_trip() {
    let mut sink = sink("values").await;
    sink.append(&records(&["s1"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    let batches = read_all(&sink).await;
    let batch = batches.first().expect("one batch");
    let schema = batch.schema();

    let idx = schema.index_of("span_id").expect("span_id column");
    let col = batch
        .column(idx)
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .expect("span_id is a string column");
    assert_eq!(col.value(0), "s1");

    let idx = schema.index_of("start_time").expect("start_time column");
    assert_eq!(
        schema.field(idx).data_type(),
        &arrow::datatypes::DataType::Timestamp(
            arrow::datatypes::TimeUnit::Microsecond,
            Some(iceberg::arrow::UTC_TIME_ZONE.into()),
        ),
        "start_time should read back as a UTC timestamp"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drifted_table_is_refused() {
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::{NamespaceIdent, TableCreation};

    let dir = tempdir("drift");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");

    let wrong = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![Arc::new(NestedField::optional(
            1,
            "not_a_span_column",
            Type::Primitive(PrimitiveType::String),
        ))])
        .build()
        .expect("schema builds");
    catalog
        .create_table(
            &NamespaceIdent::new(NS.to_string()),
            TableCreation::builder()
                .name(TABLE.to_string())
                .schema(wrong)
                .properties(HashMap::from([(
                    "spurdb.table-version".to_string(),
                    "3".to_string(),
                )]))
                .build(),
        )
        .await
        .expect("create the drifted table");

    let err = match TestIcebergWriter::new(
        catalog,
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    {
        Err(e) => e,
        Ok(_) => panic!("a drifted table must be refused, not evolved"),
    };
    let msg = err.to_string();
    assert!(
        msg.contains("does not match") && msg.contains("span_id"),
        "the error should name what is missing, got: {msg}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn expiry_drops_aged_snapshots_and_keeps_the_data() {
    let mut sink = sink("expire").await;

    // More than RETAIN_LAST, so age is not the only thing doing the work.
    for i in 0..12 {
        sink.append(&records(&[&format!("s{i}")])).expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    let before = sink
        .reload()
        .await
        .expect("reload")
        .metadata()
        .snapshots()
        .len();
    assert_eq!(before, 12, "each flush should have snapshotted");

    let catalog = sink.catalog_for_test();
    let ident =
        iceberg::TableIdent::new(iceberg::NamespaceIdent::new(NS.to_string()), TABLE.into());

    let expired = spurdb::writer::iceberg::expire::expire_once(
        catalog.as_ref(),
        &ident,
        std::time::Duration::from_secs(3600),
    )
    .await
    .expect("expire with a 1h horizon");
    assert_eq!(
        expired, 0,
        "nothing is an hour old; expiry must not touch it"
    );

    let expired = spurdb::writer::iceberg::expire::expire_once(
        catalog.as_ref(),
        &ident,
        std::time::Duration::ZERO,
    )
    .await
    .expect("expire with a zero horizon");
    assert_eq!(expired, 2, "12 snapshots, 10 retained, so exactly 2 expire");

    let after = sink
        .reload()
        .await
        .expect("reload")
        .metadata()
        .snapshots()
        .len();
    assert_eq!(after, 10, "RETAIN_LAST must survive regardless of age");

    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 12, "every flushed row must still read back");
}

fn walk(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.push(p);
            }
        }
    }
    out
}

async fn live_data_files(table: &iceberg::table::Table) -> Vec<iceberg::spec::DataFile> {
    let meta = table.metadata();
    let snapshot = meta.current_snapshot().expect("a current snapshot");
    let list = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .expect("manifest list");
    let mut out = Vec::new();
    for mf in list.entries() {
        let manifest = table.manifest_reader().read(mf).await.expect("manifest");
        for entry in manifest.entries() {
            if entry.is_alive() {
                out.push(entry.data_file().clone());
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_metrics_reach_the_scrape() {
    let handle = metrics_handle();

    let dir = tempdir("metrics");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    for i in 0..4 {
        sink.append(&records(&[&format!("s{i}")])).expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    let ident =
        iceberg::TableIdent::new(iceberg::NamespaceIdent::new(NS.to_string()), TABLE.into());
    let expired = spurdb::writer::iceberg::expire::expire_once_retaining(
        catalog.as_ref(),
        &ident,
        std::time::Duration::ZERO,
        1,
    )
    .await
    .expect("expire");
    assert_eq!(expired, 3, "4 snapshots, 1 retained");

    let scrape = handle.render();
    for metric in [
        "spurdb_iceberg_expired_snapshots_total",
        "spurdb_iceberg_maintenance_duration_seconds",
    ] {
        assert!(
            scrape.contains(metric),
            "{metric} missing from the scrape -- a dashboard would show a \
             healthy zero for a pass that ran:\n{scrape}"
        );
    }
    assert!(
        scrape.contains(r#"spurdb_iceberg_maintenance_duration_seconds_count{op="expire"}"#),
        "maintenance duration must carry an op label:\n{scrape}"
    );
    // Other tests share the recorder.
    let deleted: f64 = scrape
        .lines()
        .find_map(|l| l.strip_prefix(r#"spurdb_iceberg_files_deleted_total{op="expire"} "#))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0.0);
    assert!(deleted >= 3.0, "expiry deleted files unreported:\n{scrape}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_iceberg_table_matches_the_documented_schema() {
    use arrow::array::Array;

    let mut sink = sink("schema-parity").await;
    sink.append(&records(&["s1"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    let batches = read_all(&sink).await;
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        1,
        "one span in, one row out"
    );
    let batch = &batches[0];
    let schema = batch.schema();

    let declared: Vec<&str> = spurdb::common::schema::v1()
        .iter()
        .map(|(n, _)| *n)
        .collect();
    let actual: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        actual, declared,
        "the committed table's columns must match schema::v1() exactly, in order"
    );

    let col = |name: &str| {
        let i = schema
            .index_of(name)
            .unwrap_or_else(|_| panic!("{name} missing"));
        batch.column(i).clone()
    };
    let str_at = |name: &str| {
        let c = col(name);
        let a = c
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap_or_else(|| panic!("{name} is not a string column"));
        a.value(0).to_string()
    };
    // A swap of two same-typed columns passes every schema check and fails here.
    assert_eq!(str_at("span_id"), "s1", "span_id round-trips verbatim");
    assert_eq!(str_at("trace_id"), "t1", "trace_id round-trips verbatim");

    assert_eq!(str_at("name"), "llm-call");
    assert_eq!(
        str_at("type"),
        "GENERATION",
        "trace.observation.type is normalised to the enum"
    );
    assert_eq!(
        str_at("provided_model_name"),
        "gpt-4o",
        "gen_ai.request.model"
    );
    assert_eq!(str_at("input"), "hello", "trace.observation.input");

    let ts_at = |name: &str| {
        let c = col(name);
        let a = c
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .unwrap_or_else(|| panic!("{name} is not timestamp(micros)"));
        a.value(0)
    };
    assert_eq!(
        ts_at("start_time"),
        1_770_757_802_596_000,
        "start_time is the span's nanos divided to micros"
    );
    assert_eq!(
        ts_at("end_time"),
        1_770_757_803_796_000,
        "end_time likewise"
    );

    let metadata = col("metadata");
    let metadata = metadata
        .as_any()
        .downcast_ref::<arrow::array::MapArray>()
        .expect("metadata is a map");
    let entries = metadata.value(0);
    let keys = entries
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap();
    let values = entries
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys.value(0), "region");
    assert_eq!(values.value(0), "us-west");

    // Catalog enrichment columns are never populated on the write path.
    if let Ok(i) = schema.index_of("cost_details") {
        assert!(
            batch.column(i).is_null(0),
            "no cost provided, nothing to promote"
        );
    }
}

/// Bare `WriterProperties` is uncompressed.
#[tokio::test(flavor = "multi_thread")]
async fn the_iceberg_writer_compresses() {
    let dir = tempdir("compressed");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");

    const SPANS: usize = 2_000;
    let ids: Vec<String> = (0..SPANS).map(|i| format!("s{i}")).collect();
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    sink.append(&records(&refs)).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    // Dictionary encoding alone passes a size bound.
    let file = walk(&dir)
        .into_iter()
        .find(|p| p.extension().is_some_and(|e| e == "parquet"))
        .expect("a data file was written");
    let reader = parquet::file::reader::SerializedFileReader::new(
        std::fs::File::open(&file).expect("open data file"),
    )
    .expect("read parquet footer");
    let rg = parquet::file::reader::FileReader::metadata(&reader).row_group(0);
    let uncompressed: Vec<&str> = (0..rg.num_columns())
        .filter(|&i| {
            !matches!(
                rg.column(i).compression(),
                parquet::basic::Compression::ZSTD(_)
            )
        })
        .map(|i| rg.column(i).column_path().string())
        .map(|s| Box::leak(s.into_boxed_str()) as &str)
        .collect();
    assert!(
        uncompressed.is_empty(),
        "columns not zstd: {uncompressed:?} -- a bare WriterProperties defaults \
         to UNCOMPRESSED, which measured 111 bytes/span against the object \
         sink's 18 and read as a 2.8x Iceberg regression"
    );
}

fn backdate(p: &std::path::Path, secs: u64) {
    let f = std::fs::File::options()
        .write(true)
        .open(p)
        .expect("open for backdate");
    f.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(secs))
        .expect("set_modified");
}

async fn two_day_table(
    tag: &str,
) -> (
    std::path::PathBuf,
    Arc<dyn iceberg::Catalog>,
    TestIcebergWriter,
    Vec<std::path::PathBuf>,
) {
    let dir = tempdir(tag);
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    sink.append(&records_at(&["s1"], BEFORE_MIDNIGHT))
        .expect("append");
    sink.append(&records_at(&["s2"], AFTER_MIDNIGHT))
        .expect("append");
    flush_and_publish(&mut sink).await.expect("flush");
    spurdb::writer::iceberg::expire::expire_once_retaining(
        catalog.as_ref(),
        &ident(),
        std::time::Duration::ZERO,
        1,
    )
    .await
    .unwrap();
    let mut live: Vec<_> = walk(&dir)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .collect();
    live.sort();
    assert_eq!(live.len(), 2, "one data file per day");
    (dir, catalog, sink, live)
}

async fn forge_manifest(
    table: &iceberg::table::Table,
    mf: &iceberg::spec::ManifestFile,
    out: &str,
    edit: impl Fn(&iceberg::spec::DataFile) -> Option<(iceberg::spec::DataFile, bool)>,
) -> (iceberg::spec::ManifestFile, usize) {
    let meta = table.metadata();
    let snapshot = meta.current_snapshot().expect("snapshot");
    let manifest = table.manifest_reader().read(mf).await.expect("manifest");
    let builder = iceberg::spec::ManifestWriterBuilder::new(
        table.file_io().new_output(out).expect("output"),
        Some(snapshot.snapshot_id()),
        meta.current_schema().clone(),
        meta.default_partition_spec().as_ref().clone(),
    );
    let mut w = match meta.format_version() {
        iceberg::spec::FormatVersion::V3 => builder.build_v3_data(),
        _ => builder.build_v2_data(),
    };
    let mut edited = 0;
    for e in manifest.entries() {
        let seq = e.sequence_number().expect("sequence number");
        let replaced = edit(e.data_file());
        edited += usize::from(replaced.is_some());
        match replaced.unwrap_or_else(|| (e.data_file().clone(), false)) {
            (df, true) => w.add_delete_file(df, seq, e.file_sequence_number),
            (df, false) => w.add_file(df, seq),
        }
        .expect("add entry");
    }
    let written = w.write_manifest_file().await.expect("write manifest");
    (written, edited)
}

fn files_but_metadata(dir: &std::path::Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    walk(dir)
        .into_iter()
        .filter(|p| {
            let name = p.file_name().unwrap_or_default().to_string_lossy();
            !name.ends_with(".metadata.json") && name != "version-hint.text"
        })
        .collect()
}

fn assert_files(dir: &std::path::Path, want: &std::collections::BTreeSet<std::path::PathBuf>) {
    let got = files_but_metadata(dir);
    let missing: Vec<_> = want.difference(&got).collect();
    let extra: Vec<_> = got.difference(want).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "deleted but wanted: {missing:?}\nkept but doomed: {extra:?}"
    );
}

fn local(path: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(path.strip_prefix("file://").expect("local path"))
}

async fn flushed(
    tag: &str,
    n: usize,
) -> (
    std::path::PathBuf,
    Arc<dyn iceberg::Catalog>,
    TestIcebergWriter,
) {
    let dir = tempdir(tag);
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    for i in 0..n {
        sink.append(&records(&[&format!("s{i}")])).expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    (dir, catalog, sink)
}

fn lists_by_age(table: &iceberg::table::Table) -> Vec<std::path::PathBuf> {
    let mut snaps: Vec<_> = table.metadata().snapshots().collect();
    snaps.sort_by_key(|s| s.sequence_number());
    snaps.iter().map(|s| local(s.manifest_list())).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn expiry_deletes_exactly_the_expired_manifest_lists() {
    let (dir, catalog, sink) = flushed("expire-lists", 12).await;
    let lists = lists_by_age(&sink.reload().await.expect("reload"));
    let before = files_but_metadata(&dir);
    assert!(lists.iter().all(|l| before.contains(l)));

    let expired = spurdb::writer::iceberg::expire::expire_once(
        catalog.as_ref(),
        &ident(),
        std::time::Duration::ZERO,
    )
    .await
    .expect("expire");
    assert_eq!(expired, 2);

    let mut want = before.clone();
    for l in &lists[..2] {
        assert!(want.remove(l));
    }
    assert_files(&dir, &want);
    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 12);
}

#[tokio::test(flavor = "multi_thread")]
async fn expiry_cleanup_aborts_when_a_retained_manifest_list_is_unreadable() {
    let (dir, catalog, sink) = flushed("expire-abort", 12).await;
    let lists = lists_by_age(&sink.reload().await.expect("reload"));
    std::fs::write(&lists[5], b"truncated").expect("corrupt a retained list");
    let before = files_but_metadata(&dir);
    let failures = maintenance_failures("expire_cleanup");

    let expired = spurdb::writer::iceberg::expire::expire_once(
        catalog.as_ref(),
        &ident(),
        std::time::Duration::ZERO,
    )
    .await
    .expect("the expiry commit lands");
    assert_eq!(expired, 2);
    assert_eq!(
        sink.reload()
            .await
            .expect("reload")
            .metadata()
            .snapshots()
            .len(),
        10
    );
    assert_files(&dir, &before);
    assert!(maintenance_failures("expire_cleanup") > failures);
}

async fn compacted_away(
    tag: &str,
) -> (
    std::path::PathBuf,
    Arc<dyn iceberg::Catalog>,
    TestIcebergWriter,
    [std::path::PathBuf; 4],
    iceberg::spec::DataFile,
) {
    let (dir, catalog, mut sink, live) = two_day_table(tag).await;
    let first = sink.reload().await.expect("reload");
    let first_list = local(
        first
            .metadata()
            .current_snapshot()
            .expect("snapshot")
            .manifest_list(),
    );
    let removed_df = live_data_files(&first)
        .await
        .into_iter()
        .find(|df| local(df.file_path()) == live[0])
        .expect("first day's DataFile");
    sink.append(&records_at(&["s3"], AFTER_MIDNIGHT))
        .expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    let table = sink.reload().await.expect("reload");
    let snapshot = table.metadata().current_snapshot().expect("snapshot");
    assert_eq!(
        table.metadata().format_version(),
        iceberg::spec::FormatVersion::V2
    );
    let list = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .expect("manifest list");
    let gone = removed_df.file_path().to_string();
    let mut m0 = None;
    for manifest in list.entries() {
        let body = table.manifest_reader().read(manifest).await.unwrap();
        if body
            .entries()
            .iter()
            .any(|entry| entry.data_file().file_path() == gone)
        {
            m0 = Some(manifest.clone());
            break;
        }
    }
    let m0 = m0.expect("manifest naming the removed file");
    let forged_path = m0.manifest_path.replace(".avro", "-forged.avro");
    let gone = removed_df.file_path().to_string();
    let (forged, edited) = forge_manifest(&table, &m0, &forged_path, |df| {
        (df.file_path() == gone).then(|| (df.clone(), true))
    })
    .await;
    assert_eq!(edited, 1);
    let mut w = iceberg::spec::ManifestListWriter::v2(
        table
            .file_io()
            .new_output(snapshot.manifest_list())
            .expect("output")
            .writer()
            .await
            .expect("writer"),
        snapshot.snapshot_id(),
        snapshot.parent_snapshot_id(),
        snapshot.sequence_number(),
    );
    w.add_manifests(list.entries().iter().map(|manifest| {
        if manifest.manifest_path == m0.manifest_path {
            forged.clone()
        } else {
            manifest.clone()
        }
    }))
    .expect("add manifests");
    w.close().await.expect("rewrite manifest list");
    let m0 = local(&m0.manifest_path);
    (
        dir,
        catalog,
        sink,
        [first_list, m0, live[0].clone(), live[1].clone()],
        removed_df,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn expiry_deletes_data_files_only_expired_snapshots_reached() {
    let (dir, catalog, sink, [list, m0, removed, kept], _) = compacted_away("expire-data").await;
    let before = files_but_metadata(&dir);

    let expired = spurdb::writer::iceberg::expire::expire_once_retaining(
        catalog.as_ref(),
        &ident(),
        std::time::Duration::ZERO,
        1,
    )
    .await
    .expect("expire");
    assert_eq!(expired, 1);

    let mut want = before.clone();
    for f in [&list, &m0, &removed] {
        assert!(want.remove(f), "{} was not on disk", f.display());
    }
    assert!(want.contains(&kept));
    assert_files(&dir, &want);
    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 2, "the surviving first-day row and the second flush");
}

#[tokio::test(flavor = "multi_thread")]
async fn expiry_cleanup_spares_files_a_marker_names() {
    use spurdb::writer::iceberg::markers as mk;

    let (dir, catalog, sink, [list, m0, removed, _], removed_df) =
        compacted_away("expire-marker").await;
    let table = sink.reload().await.expect("reload");
    mk::write_markers(table.file_io(), table.metadata(), &[removed_df])
        .await
        .expect("marker");
    let before = files_but_metadata(&dir);
    assert!(before
        .iter()
        .any(|p| p.to_string_lossy().contains(".spurdb/markers")));

    spurdb::writer::iceberg::expire::expire_once_retaining(
        catalog.as_ref(),
        &ident(),
        std::time::Duration::ZERO,
        1,
    )
    .await
    .expect("expire");

    let mut want = before.clone();
    for f in [&list, &m0] {
        assert!(want.remove(f));
    }
    assert!(want.contains(&removed));
    assert_files(&dir, &want);
}

/// After the first commit through it, `load_table` returns `stale`.
#[derive(Debug)]
struct StaleAfterCommit {
    inner: Arc<dyn iceberg::Catalog>,
    stale: iceberg::table::Table,
    committed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl iceberg::Catalog for StaleAfterCommit {
    async fn update_table(
        &self,
        commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::table::Table> {
        let t = self.inner.update_table(commit).await?;
        self.committed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(t)
    }
    async fn load_table(&self, t: &iceberg::TableIdent) -> iceberg::Result<iceberg::table::Table> {
        if self.committed.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(self.stale.clone());
        }
        self.inner.load_table(t).await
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

/// Only the commit's own result decides what expired.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_reload_after_expiry_deletes_nothing_live() {
    let (dir, catalog, mut sink) = flushed("expire-stale", 6).await;
    let stale = sink.reload().await.expect("reload");
    for i in 6..12 {
        sink.append(&records(&[&format!("s{i}")])).expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    let lists = lists_by_age(&sink.reload().await.expect("reload"));
    let before = files_but_metadata(&dir);
    let lagging = StaleAfterCommit {
        inner: Arc::clone(&catalog),
        stale,
        committed: false.into(),
    };

    let expired =
        spurdb::writer::iceberg::expire::expire_once(&lagging, &ident(), std::time::Duration::ZERO)
            .await
            .expect("expire");
    assert_eq!(expired, 2);

    // Leaked, never lost.
    assert_files(&dir, &before);
    assert!(lists.iter().all(|l| l.exists()));
    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 12);
}

/// `install_recorder()` works only once per process.
fn metrics_handle() -> &'static metrics_exporter_prometheus::PrometheusHandle {
    use std::sync::OnceLock;
    static H: OnceLock<metrics_exporter_prometheus::PrometheusHandle> = OnceLock::new();
    H.get_or_init(|| spurdb::common::telemetry::init_metrics().expect("recorder installs once"))
}

fn maintenance_failures(op: &str) -> f64 {
    let handle = metrics_handle();
    let needle = format!("spurdb_iceberg_maintenance_failures_total{{op=\"{op}\"}} ");
    handle
        .render()
        .lines()
        .find_map(|l| l.strip_prefix(&needle))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0.0)
}

#[tokio::test(flavor = "multi_thread")]
async fn markers_name_their_files_and_survive_until_deleted() {
    use spurdb::writer::iceberg::markers as mk;

    let dir = tempdir("markers");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    sink.append(&records(&["s1"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    let table = sink.reload().await.expect("reload");
    let io = table.file_io().clone();
    let loc = table.metadata().location().to_string();
    assert!(
        mk::scan(&io, &loc).await.expect("scan").is_empty(),
        "a marker directory never written lists as empty, not an error"
    );

    let real: Vec<String> = walk(&dir)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .map(|p| format!("file://{}", p.display()))
        .collect();
    assert_eq!(real.len(), 1, "one flush, one data file");
    let ghost = format!("{loc}/data/never-written.parquet");

    let markers = write_markers_for(&table, &[real[0].clone(), ghost.clone()]).await;
    assert_eq!(markers.len(), 2);

    let scanned = mk::scan(&io, &loc).await.expect("scan");
    assert_eq!(scanned.len(), 2, "both markers must be listed");
    let found: std::collections::HashMap<_, _> = scanned
        .iter()
        .map(|(m, ok)| (m.data_file_path.clone(), *ok))
        .collect();
    assert_eq!(
        found.get(&real[0]),
        Some(&true),
        "the marker for a written file must report its file present"
    );
    assert_eq!(
        found.get(&ghost),
        Some(&false),
        "a marker whose file was never written must report absent -- committing \
         it would reference a path that does not exist"
    );

    mk::delete_markers(&io, &markers[..1]).await;
    let after = mk::scan(&io, &loc).await.expect("rescan");
    assert_eq!(after.len(), 1, "only the deleted marker should be gone");
    assert_eq!(after[0].0.data_file_path, ghost);

    mk::delete_markers(&io, &markers[1..]).await;
    assert!(
        mk::scan(&io, &loc).await.expect("rescan").is_empty(),
        "an empty marker directory is the steady state"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn recovery_adopts_orphans_and_skips_already_committed_files() {
    use spurdb::writer::iceberg::markers as mk;

    let dir = tempdir("recover");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    sink.append(&records(&["s1"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");

    let ident =
        iceberg::TableIdent::new(iceberg::NamespaceIdent::new(NS.to_string()), TABLE.into());
    let table = sink.reload().await.expect("reload");
    let io = table.file_io().clone();
    let loc = table.metadata().location().to_string();
    let rows_before: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows_before, 1);

    let committed: Vec<String> = walk(&dir)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .map(|p| format!("file://{}", p.display()))
        .collect();
    assert_eq!(committed.len(), 1);
    write_markers_for(&table, &committed).await;

    let (adopted, skipped) = mk::recover_once(catalog.as_ref(), &ident, ADOPT_ANY_AGE)
        .await
        .expect("recover");
    assert_eq!(
        adopted, 0,
        "a file already in the table must NOT be re-appended -- fast_append \
         has no dedup, so it would double-count its rows"
    );
    assert_eq!(skipped, 0, "its data file exists, so it is not a skip");
    let rows_after: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows_after, rows_before, "row count must not move");
    assert!(
        mk::scan(&io, &loc).await.expect("scan").is_empty(),
        "the stale marker must be cleared, or every pass repeats this work"
    );

    let ghost = format!("{loc}/data/never-written.parquet");
    write_markers_for(&table, &[ghost]).await;
    let (adopted, skipped) = mk::recover_once(catalog.as_ref(), &ident, ADOPT_ANY_AGE)
        .await
        .expect("recover ghost");
    assert_eq!(adopted, 0);
    assert_eq!(skipped, 1, "a marker with no file is a skip");
    assert_eq!(
        mk::scan(&io, &loc).await.expect("scan").len(),
        1,
        "it must be left in place for a later pass"
    );
}

const BEFORE_MIDNIGHT: u64 = 1_770_767_999_000_000_000;
const AFTER_MIDNIGHT: u64 = 1_770_768_001_000_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn the_table_is_partitioned_by_start_time_day() {
    let s = sink("part-spec").await;
    let table = s.reload().await.expect("reload");
    let spec = table.metadata().default_partition_spec().clone();
    assert_eq!(spec.fields().len(), 1);
    assert_eq!(spec.fields()[0].name, "start_time_day");
    assert_eq!(spec.fields()[0].transform, iceberg::spec::Transform::Day);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_across_midnight_commits_one_file_per_day() {
    use iceberg::spec::{Literal, Struct};
    let mut s = sink("part-midnight").await;
    let mut recs = records_at(&["a", "b"], BEFORE_MIDNIGHT);
    recs.extend(records_at(&["c"], AFTER_MIDNIGHT));
    s.append(&recs).expect("append");
    flush_and_publish(&mut s).await.expect("flush");

    let table = s.reload().await.expect("reload");
    let files = live_data_files(&table).await;
    assert_eq!(files.len(), 2, "one file per day");
    let mut parts: Vec<Struct> = files.iter().map(|f| f.partition().clone()).collect();
    parts.sort_by_key(|p| format!("{p:?}"));
    assert_eq!(
        parts,
        vec![
            Struct::from_iter([Some(Literal::date(20494))]),
            Struct::from_iter([Some(Literal::date(20495))]),
        ]
    );
    let rows: usize = read_all(&s).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_the_version_is_refused() {
    use iceberg::{NamespaceIdent, TableCreation};
    let dir = tempdir("part-unpartitioned");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    catalog
        .create_table(
            &NamespaceIdent::new(NS.to_string()),
            TableCreation::builder()
                .name(TABLE.to_string())
                .schema(spurdb::writer::iceberg::table::iceberg_schema_pub().expect("schema"))
                .build(),
        )
        .await
        .expect("create unpartitioned table");
    let err = match TestIcebergWriter::new(
        catalog,
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    {
        Err(e) => e.to_string(),
        Ok(_) => panic!("a table without spurdb.table-version must be refused"),
    };
    assert!(
        err.contains("spurdb.table-version=<unset>")
            && err.contains(TABLE)
            && err.contains("new table name"),
        "got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_previous_table_version_is_refused() {
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::{NamespaceIdent, TableCreation};
    let dir = tempdir("previous-table-version");
    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    // The previous physical schema stored time columns as naive UTC timestamps.
    let mut fields = spurdb::writer::iceberg::table::iceberg_schema_pub()
        .expect("schema")
        .as_struct()
        .fields()
        .to_vec();
    for (i, (name, _)) in spurdb::common::schema::v1().iter().enumerate() {
        if spurdb::common::schema::is_time_column(name) {
            fields[i] = Arc::new(NestedField::optional(
                i as i32 + 1,
                *name,
                Type::Primitive(PrimitiveType::Timestamp),
            ));
        }
    }
    let old_schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .expect("old schema builds");
    catalog
        .create_table(
            &NamespaceIdent::new(NS.to_string()),
            TableCreation::builder()
                .name(TABLE.to_string())
                .schema(old_schema)
                .properties(HashMap::from([(
                    "spurdb.table-version".to_string(),
                    "2".to_string(),
                )]))
                .build(),
        )
        .await
        .expect("create previous-version table");
    let err = match TestIcebergWriter::new(
        catalog,
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    {
        Err(e) => e.to_string(),
        Ok(_) => panic!("a previous-version table must be refused"),
    };
    assert!(
        err.contains("spurdb.table-version=2")
            && err.contains("this build needs 3")
            && err.contains("new table name"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_table_carries_the_version() {
    let dir = tempdir("table-version");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    let table = sink.reload().await.expect("reload");
    assert_eq!(
        table
            .metadata()
            .properties()
            .get("spurdb.table-version")
            .map(String::as_str),
        Some("3")
    );
    TestIcebergWriter::new(
        catalog,
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("reopen");
}

#[tokio::test(flavor = "multi_thread")]
async fn recovery_refuses_an_unversioned_table() {
    use iceberg::{NamespaceIdent, TableCreation, TableIdent};
    let dir = tempdir("recover-unversioned");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    catalog
        .create_table(
            &NamespaceIdent::new(NS.to_string()),
            TableCreation::builder()
                .name(TABLE.to_string())
                .schema(spurdb::writer::iceberg::table::iceberg_schema_pub().expect("schema"))
                .build(),
        )
        .await
        .expect("create unpartitioned table");
    let ident = TableIdent::new(NamespaceIdent::new(NS.to_string()), TABLE.into());
    let err =
        spurdb::writer::iceberg::markers::recover_once(catalog.as_ref(), &ident, ADOPT_ANY_AGE)
            .await
            .expect_err("recovering into a table without the version must be refused")
            .to_string();
    assert!(err.contains("use a new table name"), "got: {err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn recovery_adopts_an_orphan_into_its_day_partition() {
    use iceberg::spec::{Literal, Struct};
    use spurdb::writer::iceberg::markers as mk;

    let dir = tempdir("recover-partitioned");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    let recs = records_at(&["a"], BEFORE_MIDNIGHT);
    sink.append(&recs).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");
    let batches: Vec<_> = spurdb::writer::arrow_batch::build(&recs)
        .expect("batches")
        .into_iter()
        .map(|tb| tb.batch)
        .collect();

    let table = sink.reload().await.expect("reload");
    let orphans = support::write_uncommitted_files(
        &table,
        "orphan",
        99,
        batches,
        parquet::basic::Compression::ZSTD(Default::default()),
    )
    .await
    .expect("write orphan");
    assert_eq!(orphans.len(), 1);
    mk::write_markers(table.file_io(), table.metadata(), &orphans)
        .await
        .expect("marker");

    let ident =
        iceberg::TableIdent::new(iceberg::NamespaceIdent::new(NS.to_string()), TABLE.into());
    let (adopted, skipped) = mk::recover_once(catalog.as_ref(), &ident, ADOPT_ANY_AGE)
        .await
        .expect("recovery must adopt a file in a partitioned table");
    assert_eq!((adopted, skipped), (1, 0));

    let table = sink.reload().await.expect("reload");
    let files = live_data_files(&table).await;
    let adopted_file = files
        .iter()
        .find(|f| f.file_path() == orphans[0].file_path())
        .expect("the orphan is now live");
    assert_eq!(
        adopted_file.partition(),
        &Struct::from_iter([Some(Literal::date(20494))])
    );
    assert_eq!(adopted_file.partition(), orphans[0].partition());
    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 2, "the original row plus the adopted copy");
}

async fn uncommitted_file(
    tag: &str,
) -> (
    TestIcebergWriter,
    iceberg::table::Table,
    iceberg::spec::DataFile,
) {
    let (sink, table, mut files) = uncommitted_files(tag, &records(&["s1", "s2"])).await;
    assert_eq!(files.len(), 1);
    (sink, table, files.pop().expect("one file"))
}

async fn uncommitted_files(
    tag: &str,
    recs: &[spurdb::writer::sink::SpanRecord],
) -> (
    TestIcebergWriter,
    iceberg::table::Table,
    Vec<iceberg::spec::DataFile>,
) {
    let dir = tempdir(tag);
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    let table = sink.reload().await.expect("reload");
    let batches: Vec<_> = spurdb::writer::arrow_batch::build(recs)
        .expect("batches")
        .into_iter()
        .map(|tb| tb.batch)
        .collect();
    let files = support::write_uncommitted_files(
        &table,
        "crashed",
        0,
        batches,
        parquet::basic::Compression::ZSTD(Default::default()),
    )
    .await
    .expect("write");
    (sink, table, files)
}

fn ident() -> iceberg::TableIdent {
    iceberg::TableIdent::new(iceberg::NamespaceIdent::new(NS.to_string()), TABLE.into())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_marker_carries_a_data_file_that_round_trips() {
    use spurdb::writer::iceberg::markers as mk;

    let (sink, table, original) = uncommitted_file("marker-roundtrip").await;
    assert!(
        !original.lower_bounds().is_empty(),
        "the fixture must carry bounds, or their loss is invisible"
    );
    let (io, loc) = (table.file_io(), table.metadata().location());
    mk::write_markers(io, table.metadata(), std::slice::from_ref(&original))
        .await
        .expect("marker");
    let corrupt = format!("{loc}/.spurdb/markers/corrupt.marker");
    let mut body = b"SPM1".to_vec();
    body.extend_from_slice(&[0x4f, 0x62, 0x6a, 0x01, 0x04]);
    io.new_output(&corrupt)
        .expect("output")
        .write(body.into())
        .await
        .expect("write corrupt marker");

    let catalog = sink.catalog_for_test();
    let (adopted, skipped) = mk::recover_once(catalog.as_ref(), &ident(), ADOPT_ANY_AGE)
        .await
        .expect("recover");
    assert_eq!(
        (adopted, skipped),
        (1, 1),
        "the corrupt marker counts as skipped"
    );
    let committed = live_data_files(&sink.reload().await.expect("reload")).await;
    assert_eq!(
        committed,
        vec![original],
        "the adopted DataFile is the written one"
    );
    assert!(
        io.exists(&corrupt).await.expect("exists"),
        "an unreadable marker is left for a later pass"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unadoptable_marker_does_not_block_the_rest() {
    use spurdb::writer::iceberg::markers as mk;

    let (sink, table, good) = uncommitted_file("marker-one-bad").await;
    let (io, loc) = (table.file_io(), table.metadata().location());
    let bad = format!("{loc}/data/not-parquet.parquet");
    io.new_output(&bad)
        .expect("output")
        .write(b"not a parquet footer".to_vec().into())
        .await
        .expect("write");
    mk::write_path_only_marker(io, loc, &bad)
        .await
        .expect("bad marker");
    mk::write_markers(io, table.metadata(), std::slice::from_ref(&good))
        .await
        .expect("good marker");

    let catalog = sink.catalog_for_test();
    let (adopted, skipped) = mk::recover_once(catalog.as_ref(), &ident(), ADOPT_ANY_AGE)
        .await
        .expect("recover");
    assert_eq!((adopted, skipped), (1, 1));
    let left: Vec<String> = mk::scan(io, loc)
        .await
        .expect("scan")
        .into_iter()
        .map(|(m, _)| m.data_file_path)
        .collect();
    assert_eq!(left, vec![bad], "only the bad marker stays");
    let committed = live_data_files(&sink.reload().await.expect("reload")).await;
    assert_eq!(committed, vec![good]);
}

#[tokio::test(flavor = "multi_thread")]
async fn old_path_only_markers_are_still_adopted() {
    use spurdb::writer::iceberg::markers as mk;

    use iceberg::spec::{Literal, Struct};

    let (sink, table, mut files) = uncommitted_files(
        "marker-path-only",
        &records_at(&["s1", "s2"], AFTER_MIDNIGHT),
    )
    .await;
    let original = files.pop().expect("one file");
    let (io, loc) = (table.file_io(), table.metadata().location());
    mk::write_path_only_marker(io, loc, original.file_path())
        .await
        .expect("marker");

    let catalog = sink.catalog_for_test();
    let (adopted, skipped) = mk::recover_once(catalog.as_ref(), &ident(), ADOPT_ANY_AGE)
        .await
        .expect("recover");
    assert_eq!((adopted, skipped), (1, 0));
    assert!(mk::scan(io, loc).await.expect("scan").is_empty());
    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 2);

    let committed = live_data_files(&sink.reload().await.expect("reload")).await;
    assert_eq!(committed.len(), 1);
    let rebuilt = &committed[0];
    assert_eq!(rebuilt.file_path(), original.file_path());
    assert_eq!(rebuilt.record_count(), original.record_count());
    assert_eq!(rebuilt.file_size_in_bytes(), original.file_size_in_bytes());
    assert_eq!(rebuilt.column_sizes(), original.column_sizes());
    assert_eq!(rebuilt.value_counts(), original.value_counts());
    assert_eq!(rebuilt.null_value_counts(), original.null_value_counts());
    assert!(rebuilt.lower_bounds().is_empty() && rebuilt.upper_bounds().is_empty());
    assert_eq!(
        rebuilt.partition(),
        &Struct::from_iter([Some(Literal::date(20495))]),
        "the footer's start_time puts it in its day"
    );
    assert_eq!(rebuilt.partition(), original.partition());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_path_only_marker_spanning_two_days_is_left() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use spurdb::writer::iceberg::markers as mk;

    let mut recs = records_at(&["a"], BEFORE_MIDNIGHT);
    recs.extend(records_at(&["b"], AFTER_MIDNIGHT));
    let (sink, table, files) = uncommitted_files("marker-two-days", &recs).await;
    assert_eq!(files.len(), 2);
    let mut batches = Vec::new();
    for f in &files {
        let local = f.file_path().strip_prefix("file://").expect("local");
        let r = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(local).expect("open"))
            .expect("parquet")
            .build()
            .expect("reader");
        batches.extend(r.map(|b| b.expect("batch")));
    }
    let (io, loc) = (table.file_io(), table.metadata().location());
    let both = format!("{loc}/two-days.parquet");
    let out = std::fs::File::create(both.strip_prefix("file://").expect("local")).expect("create");
    let mut w = parquet::arrow::ArrowWriter::try_new(out, batches[0].schema(), None).expect("w");
    for b in &batches {
        w.write(b).expect("write");
    }
    w.close().expect("close");
    mk::write_path_only_marker(io, loc, &both)
        .await
        .expect("marker");

    let catalog = sink.catalog_for_test();
    let (adopted, skipped) = mk::recover_once(catalog.as_ref(), &ident(), ADOPT_ANY_AGE)
        .await
        .expect("recover");
    assert_eq!((adopted, skipped), (0, 1));
    let left: Vec<String> = mk::scan(io, loc)
        .await
        .expect("scan")
        .into_iter()
        .map(|(m, _)| m.data_file_path)
        .collect();
    assert_eq!(left, vec![both]);
    assert!(sink
        .reload()
        .await
        .expect("reload")
        .metadata()
        .current_snapshot()
        .is_none());
}

/// Lands `land` during the first `load_table` and returns the snapshot from before it.
#[derive(Debug)]
struct LandsDuringFirstLoad {
    inner: Arc<dyn iceberg::Catalog>,
    land: std::sync::Mutex<Option<iceberg::spec::DataFile>>,
}

#[async_trait::async_trait]
impl iceberg::Catalog for LandsDuringFirstLoad {
    async fn update_table(
        &self,
        commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::table::Table> {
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
        let before = self.inner.load_table(t).await?;
        let pending = self.land.lock().unwrap().take();
        if let Some(file) = pending {
            use iceberg::transaction::ApplyTransactionAction;
            let path = file.file_path().to_string();
            let tx = iceberg::transaction::Transaction::new(&before);
            tx.fast_append()
                .add_data_files(vec![file])
                .apply(tx)?
                .commit(self.inner.as_ref())
                .await?;
            spurdb::writer::iceberg::markers::release([path]);
        }
        Ok(before)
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

#[tokio::test(flavor = "multi_thread")]
async fn a_file_landed_during_the_scan_is_not_re_appended() {
    use spurdb::writer::iceberg::markers as mk;

    let dir = tempdir("landed-during-scan");
    let warehouse = format!("file://{}", dir.display());
    let real = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(real.as_ref(), NS).await.expect("ns");
    let sink = TestIcebergWriter::new(
        Arc::clone(&real),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    let ident =
        iceberg::TableIdent::new(iceberg::NamespaceIdent::new(NS.to_string()), TABLE.into());
    let table = real.load_table(&ident).await.expect("load");
    let (io, loc) = (
        table.file_io().clone(),
        table.metadata().location().to_string(),
    );

    let batches: Vec<_> = spurdb::writer::arrow_batch::build(&records(&["s1"]))
        .expect("batches")
        .into_iter()
        .map(|tb| tb.batch)
        .collect();
    let mut files = support::write_uncommitted_files(
        &table,
        "live",
        0,
        batches,
        parquet::basic::Compression::ZSTD(Default::default()),
    )
    .await
    .expect("write");
    let file = files.pop().expect("one file");
    let path = file.file_path().to_string();
    mk::Claim::new(vec![path.clone()]).hand_off();
    mk::write_markers(&io, table.metadata(), std::slice::from_ref(&file))
        .await
        .expect("marker");

    let racing = LandsDuringFirstLoad {
        inner: Arc::clone(&real),
        land: std::sync::Mutex::new(Some(file)),
    };
    let (adopted, _) = mk::recover_once(&racing, &ident, ADOPT_ANY_AGE)
        .await
        .expect("recovery must not fail on a file the tier just landed");
    assert_eq!(adopted, 0, "landed by the tier, so not adopted");
    assert!(
        mk::scan(&io, &loc).await.expect("scan").is_empty(),
        "its marker is stale and deleted"
    );
    let rows: usize = read_all(&sink).await.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 1, "exactly the tier's commit");
}

async fn write_markers_for(
    table: &iceberg::table::Table,
    paths: &[String],
) -> Vec<spurdb::writer::iceberg::markers::Marker> {
    use spurdb::writer::iceberg::markers as mk;
    let io = table.file_io();
    let mut files = Vec::new();
    for p in paths {
        files.push(if io.exists(p).await.expect("exists") {
            mk::data_file_from_footer(io, table.metadata(), p)
                .await
                .expect("footer")
        } else {
            iceberg::spec::DataFileBuilder::default()
                .content(iceberg::spec::DataContentType::Data)
                .file_path(p.clone())
                .file_format(iceberg::spec::DataFileFormat::Parquet)
                .partition(iceberg::spec::Struct::from_iter([Some(
                    iceberg::spec::Literal::date(0),
                )]))
                .record_count(1)
                .file_size_in_bytes(1)
                .build()
                .expect("stub data file")
        });
    }
    mk::write_markers(io, table.metadata(), &files)
        .await
        .expect("markers")
}

static COMMIT_UNKNOWN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn data_files_in(
    table: &iceberg::table::Table,
    snapshot: &iceberg::spec::SnapshotRef,
) -> Vec<iceberg::spec::DataFile> {
    let list = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .expect("manifest list");
    let mut out = Vec::new();
    for mf in list.entries() {
        if mf.added_snapshot_id != snapshot.snapshot_id() {
            continue;
        }
        let manifest = table.manifest_reader().read(mf).await.expect("manifest");
        for entry in manifest.entries() {
            if entry.is_alive() {
                out.push(entry.data_file().clone());
            }
        }
    }
    out
}

#[derive(Debug, Clone, Copy)]
enum OnCommit {
    Land,
    Reject,
    /// Appends the same files in its own snapshot, then reports a retryable conflict.
    RaceSameFiles,
    RaceOneFile,
}

/// First commit errors with `kind` after `on_commit`; later loads succeed iff `reload_ok`.
#[derive(Debug)]
struct ErrorsAfterCommit {
    inner: Arc<dyn iceberg::Catalog>,
    on_commit: OnCommit,
    kind: iceberg::ErrorKind,
    reload_ok: bool,
    committed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl iceberg::Catalog for ErrorsAfterCommit {
    async fn update_table(
        &self,
        mut commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::table::Table> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.committed.swap(true, SeqCst) {
            return self.inner.update_table(commit).await;
        }
        match self.on_commit {
            OnCommit::Land => {
                self.inner.update_table(commit).await?;
            }
            OnCommit::Reject => {}
            OnCommit::RaceSameFiles | OnCommit::RaceOneFile => {
                use iceberg::transaction::ApplyTransactionAction;
                let table = self.inner.load_table(commit.identifier()).await?;
                let snapshot = commit
                    .take_updates()
                    .into_iter()
                    .find_map(|u| match u {
                        iceberg::TableUpdate::AddSnapshot { snapshot } => Some(Arc::new(snapshot)),
                        _ => None,
                    })
                    .expect("an append adds a snapshot");
                let mut files = data_files_in(&table, &snapshot).await;
                if matches!(self.on_commit, OnCommit::RaceOneFile) {
                    files.truncate(1);
                }
                let tx = iceberg::transaction::Transaction::new(&table);
                tx.fast_append()
                    .add_data_files(files)
                    .apply(tx)?
                    .commit(self.inner.as_ref())
                    .await?;
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::CatalogCommitConflicts,
                    "injected conflict",
                )
                .with_retryable(true));
            }
        }
        Err(iceberg::Error::new(
            self.kind,
            "injected error after commit",
        ))
    }
    async fn load_table(&self, t: &iceberg::TableIdent) -> iceberg::Result<iceberg::table::Table> {
        if self.committed.load(std::sync::atomic::Ordering::SeqCst) && !self.reload_ok {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "injected reload failure",
            ));
        }
        self.inner.load_table(t).await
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

#[tokio::test(flavor = "multi_thread")]
async fn the_reconcile_scan_reads_only_manifests_added_since_the_base() {
    use spurdb::writer::iceberg::metadata::manifests_added_since;

    let mut sink = sink("reconcile-bound").await;
    let empty = sink.reload().await.expect("reload");
    for id in ["a", "b", "c"] {
        sink.append(&records(&[id])).expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    let base = sink.reload().await.expect("reload");
    sink.append(&records(&["d"])).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");
    let table = sink.reload().await.expect("reload");
    let current = table.metadata().current_snapshot().expect("snapshot");
    let list = table
        .manifest_list_reader(current)
        .load()
        .await
        .expect("manifest list");
    assert_eq!(
        list.entries().len(),
        4,
        "every append's manifest is carried"
    );

    let selected = manifests_added_since(list.entries(), &base);
    assert_eq!(selected.len(), 1, "only the manifest added after the base");
    assert_eq!(selected[0].added_snapshot_id, current.snapshot_id());
    assert_eq!(
        manifests_added_since(list.entries(), &empty).len(),
        4,
        "a base with no snapshot selects every manifest"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sql_catalog_shares_commits_across_instances() {
    let dir = tempdir("sqlcat");
    let cfg = spurdb::common::config::IcebergConfig {
        schema_version: spurdb::common::schema::SchemaVersion::V1,
        namespace: NS.into(),
        table: TABLE.into(),
        catalog: spurdb::common::config::CatalogKind::Sql,
        catalog_uri: Some(format!("sqlite://{}/catalog.db?mode=rwc", dir.display())),
        warehouse: format!("file://{}", dir.display()),
        commit_interval: NO_WAIT,
        expire_interval: None,
        expire_older_than: std::time::Duration::from_secs(3600),
        recovery_interval: None,
        recovery_min_age: std::time::Duration::from_secs(60),
        catalog_timeout: std::time::Duration::from_secs(15),
        commit_timeout: std::time::Duration::from_secs(30),
        s3_path_style_access: false,
    };
    let mut writer = TestIcebergWriter::from_config(&cfg).await.expect("writer");
    writer
        .append(&records(&["s1", "s2", "s3"]))
        .expect("append");
    assert_eq!(flush_and_publish(&mut writer).await.expect("flush"), 3);
    drop(writer);

    let reader = spurdb::common::catalog::catalog_from_config(&cfg)
        .await
        .expect("second catalog");
    let ident = iceberg::TableIdent::from_strs([NS, TABLE]).unwrap();
    let table = reader.load_table(&ident).await.expect("load");
    let batches: Vec<_> = table
        .scan()
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);

    let restarted = TestIcebergWriter::from_config(&cfg)
        .await
        .expect("restarted writer");
    let rows: usize = read_all(&restarted)
        .await
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(rows, 3, "a restart must resume the table, not recreate it");
}

async fn row_count(catalog: &dyn iceberg::Catalog, ident: &iceberg::TableIdent) -> usize {
    let table = catalog.load_table(ident).await.expect("load");
    if table.metadata().current_snapshot().is_none() {
        return 0;
    }
    let batches: Vec<arrow::record_batch::RecordBatch> = table
        .scan()
        .build()
        .expect("scan builds")
        .to_arrow()
        .await
        .expect("scan runs")
        .try_collect()
        .await
        .expect("collect");
    batches.iter().map(|b| b.num_rows()).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn published_files_clear_their_recovery_markers() {
    use spurdb::writer::iceberg::markers as mk;

    let dir = tempdir("ack-on-write");
    let warehouse = format!("file://{}", dir.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        NO_WAIT,
    )
    .await
    .expect("sink");
    sink.append(&records(&["s1", "s2"])).expect("append");
    assert_eq!(sink.flush().await.expect("published"), 2);

    let ident = iceberg::TableIdent::from_strs([NS, TABLE]).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while row_count(catalog.as_ref(), &ident).await < 2 {
        assert!(std::time::Instant::now() < deadline, "never committed");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let table = catalog.load_table(&ident).await.expect("load");
    let (io, loc) = (table.file_io(), table.metadata().location());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !mk::scan(io, loc).await.expect("scan").is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "markers outlived the commit"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(row_count(catalog.as_ref(), &ident).await, 2);
}

/// Never answers `load_table` (when `load` is set) or `update_table` (when `commit`): a dead connection.
#[derive(Debug)]
struct Hangs {
    inner: Arc<dyn iceberg::Catalog>,
    load: std::sync::atomic::AtomicBool,
    commit: bool,
}

#[async_trait::async_trait]
impl iceberg::Catalog for Hangs {
    async fn load_table(&self, t: &iceberg::TableIdent) -> iceberg::Result<iceberg::table::Table> {
        if self.load.load(std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.load_table(t).await
    }
    async fn update_table(
        &self,
        commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::table::Table> {
        if self.commit {
            std::future::pending::<()>().await;
        }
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

#[tokio::test]
async fn new_tables_identify_the_v1_trace_schema() {
    let mut sink = sink("schema-v1-property").await;
    sink.append(&records(&["s1"])).unwrap();
    flush_and_publish(&mut sink).await.unwrap();
    let table = sink.reload().await.unwrap();
    assert_eq!(
        table
            .metadata()
            .properties()
            .get(spurdb::common::schema::VERSION_METADATA_KEY)
            .map(String::as_str),
        Some("V1")
    );
    let files = live_data_files(&table).await;
    let path = files[0].file_path().strip_prefix("file://").unwrap();
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(path).unwrap(),
    )
    .unwrap();
    assert_eq!(
        reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        spurdb::common::schema::v1()
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
    );
    assert!(reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .any(
            |entry| entry.key == spurdb::common::schema::VERSION_METADATA_KEY
                && entry.value.as_deref() == Some("V1")
        ));
    let fields = table.metadata().current_schema().as_struct().fields();
    assert_eq!(fields.len(), 43);
    assert!(fields.iter().all(|field| !field.required));
    assert_eq!(
        fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        spurdb::common::schema::v1()
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
    );
}

async fn settle_publication() {
    assert_eq!(
        spurdb::writer::iceberg::committer::settle_async_commits(std::time::Duration::from_secs(
            10
        ))
        .await,
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_publication_reconciles_landed_rejected_and_partial_commits() {
    use iceberg::ErrorKind;
    use spurdb::writer::iceberg::markers;
    let _guard = COMMIT_UNKNOWN.lock().await;
    for (label, action, kind, reload_ok, live_rows, claimed) in [
        (
            "landed-error",
            OnCommit::Land,
            ErrorKind::Unexpected,
            true,
            2,
            false,
        ),
        (
            "raced-files",
            OnCommit::RaceSameFiles,
            ErrorKind::Unexpected,
            true,
            2,
            false,
        ),
        (
            "rejected",
            OnCommit::Reject,
            ErrorKind::PreconditionFailed,
            true,
            0,
            false,
        ),
        (
            "unknown",
            OnCommit::Reject,
            ErrorKind::Unexpected,
            true,
            0,
            true,
        ),
        (
            "reload-error",
            OnCommit::Land,
            ErrorKind::Unexpected,
            false,
            2,
            true,
        ),
        (
            "partial",
            OnCommit::RaceOneFile,
            ErrorKind::Unexpected,
            true,
            1,
            true,
        ),
    ] {
        let dir = tempdir(label);
        let catalog = memory_catalog(&format!("file://{}", dir.display()))
            .await
            .unwrap();
        ensure_namespace(catalog.as_ref(), NS).await.unwrap();
        let faults = Arc::new(ErrorsAfterCommit {
            inner: catalog.clone(),
            on_commit: action,
            kind,
            reload_ok,
            committed: std::sync::atomic::AtomicBool::new(false),
        });
        use spurdb::writer::committer::Committer;
        use spurdb::writer::iceberg::committer::{IcebergCommitRequest, IcebergCommitter};
        let cfg = commit_config();
        let committer = IcebergCommitter::with_catalog(&cfg, faults).await.unwrap();
        let table = committer.table();
        let mut rows = records_at(&["one"], 1_770_757_802_596_000_000);
        rows.extend(records_at(&["two"], 1_770_844_202_596_000_000));
        let batches = spurdb::writer::arrow_batch::build(&rows)
            .unwrap()
            .into_iter()
            .map(|b| b.batch)
            .collect();
        let files = support::write_uncommitted_files(
            &table,
            "outcomes",
            0,
            batches,
            parquet::basic::Compression::UNCOMPRESSED,
        )
        .await
        .unwrap();
        let paths: Vec<_> = files.iter().map(|f| f.file_path().to_string()).collect();
        let claim = markers::Claim::new(paths.clone());
        let pending_markers = markers::write_markers(table.file_io(), table.metadata(), &files)
            .await
            .unwrap();
        committer
            .register(IcebergCommitRequest {
                files,
                markers: pending_markers,
                marker_store: markers::MarkerStore::new(
                    table.file_io().clone(),
                    table.metadata().location(),
                ),
                claim,
            })
            .await
            .unwrap();
        assert_eq!(paths.len(), 2, "{label}: one physical file per day");
        settle_publication().await;
        let table = catalog.load_table(&ident()).await.unwrap();
        assert_eq!(
            row_count(catalog.as_ref(), &ident()).await,
            live_rows,
            "{label}"
        );
        for path in &paths {
            assert!(
                std::path::Path::new(&local(path)).exists(),
                "{label}: durable data retained"
            );
            assert_eq!(
                markers::is_claimed(path),
                claimed,
                "{label}: exact file ownership"
            );
        }
        let retained = markers::scan(table.file_io(), table.metadata().location())
            .await
            .unwrap();
        assert_eq!(
            retained.len(),
            if live_rows == 2 && !claimed { 0 } else { 2 },
            "{label}: only confirmed publication clears markers"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_publication_bounds_hung_catalog_operations_and_retains_files() {
    use spurdb::writer::iceberg::markers;
    let _guard = COMMIT_UNKNOWN.lock().await;
    for commit in [true, false] {
        let dir = tempdir(if commit { "hung-commit" } else { "hung-load" });
        let catalog = memory_catalog(&format!("file://{}", dir.display()))
            .await
            .unwrap();
        ensure_namespace(catalog.as_ref(), NS).await.unwrap();
        let hangs = Arc::new(Hangs {
            inner: catalog.clone(),
            load: std::sync::atomic::AtomicBool::new(false),
            commit,
        });
        let mut writer = TestIcebergWriter::new(
            hangs.clone(),
            NS,
            TABLE,
            spurdb::common::schema::SchemaVersion::V1,
            NO_WAIT,
        )
        .await
        .unwrap();
        hangs
            .load
            .store(!commit, std::sync::atomic::Ordering::SeqCst);
        writer.append(&records(&["one"])).unwrap();
        let (_, paths) = writer.durable_flush().await.unwrap();
        settle_publication().await;
        let table = catalog.load_table(&ident()).await.unwrap();
        assert_eq!(row_count(catalog.as_ref(), &ident()).await, 0);
        assert_eq!(
            markers::scan(table.file_io(), table.metadata().location())
                .await
                .unwrap()
                .len(),
            1
        );
        for path in paths {
            assert!(
                markers::is_claimed(&path),
                "timed-out operations retain ownership"
            );
            assert!(
                local(&path).exists(),
                "timed-out operations retain durable data"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_publication_coalesces_durable_handoffs() {
    let dir = tempdir("worker-coalescing");
    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .unwrap();
    ensure_namespace(catalog.as_ref(), NS).await.unwrap();
    let mut writer = TestIcebergWriter::new(
        catalog.clone(),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        std::time::Duration::from_millis(250),
    )
    .await
    .unwrap();
    for index in 0..8 {
        writer
            .append(&records(&[&format!("span-{index}")]))
            .unwrap();
        writer.durable_flush().await.unwrap();
    }
    settle_publication().await;
    let table = catalog.load_table(&ident()).await.unwrap();
    assert_eq!(row_count(catalog.as_ref(), &ident()).await, 8);
    assert!(
        table.metadata().snapshots().count() < 8,
        "several durable files share a snapshot"
    );
}

fn commit_config() -> spurdb::common::config::IcebergConfig {
    spurdb::common::config::IcebergConfig {
        namespace: NS.into(),
        table: TABLE.into(),
        schema_version: spurdb::common::schema::SchemaVersion::V1,
        catalog: spurdb::common::config::CatalogKind::Memory,
        catalog_uri: None,
        warehouse: String::new(),
        commit_interval: std::time::Duration::ZERO,
        expire_interval: None,
        expire_older_than: std::time::Duration::from_secs(86400),
        recovery_interval: None,
        recovery_min_age: std::time::Duration::ZERO,
        catalog_timeout: std::time::Duration::from_secs(2),
        commit_timeout: std::time::Duration::from_secs(2),
        s3_path_style_access: false,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn recovery_skips_fresh_markers_and_adopts_aged_markers() {
    use spurdb::writer::iceberg::markers;
    let (writer, table, file) = uncommitted_file("marker-minimum-age").await;
    let pending = markers::write_markers(table.file_io(), table.metadata(), &[file])
        .await
        .unwrap();
    let catalog = writer.catalog_for_test();
    let minimum = std::time::Duration::from_secs(3600);
    let (adopted, _) = markers::recover_once(catalog.as_ref(), &ident(), minimum)
        .await
        .unwrap();
    assert_eq!(adopted, 0, "fresh markers can belong to active writes");
    assert!(writer
        .reload()
        .await
        .unwrap()
        .metadata()
        .current_snapshot()
        .is_none());
    for marker in pending {
        backdate(&local(&marker.path), 7200);
    }
    let (adopted, _) = markers::recover_once(catalog.as_ref(), &ident(), minimum)
        .await
        .unwrap();
    assert_eq!(adopted, 1);
    assert_eq!(row_count(catalog.as_ref(), &ident()).await, 2);
    assert_eq!(
        markers::recover_once(catalog.as_ref(), &ident(), minimum)
            .await
            .unwrap()
            .0,
        0,
        "already adopted data is not appended twice"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn recovery_respects_live_file_claims() {
    use spurdb::writer::iceberg::markers;
    let (writer, table, file) = uncommitted_file("active-file-claim").await;
    let claim = markers::Claim::new(vec![file.file_path().to_string()]);
    markers::write_markers(table.file_io(), table.metadata(), &[file])
        .await
        .unwrap();
    let catalog = writer.catalog_for_test();
    assert_eq!(
        markers::recover_once(catalog.as_ref(), &ident(), std::time::Duration::ZERO)
            .await
            .unwrap()
            .0,
        0,
        "recovery must not append a file owned by a live publication"
    );
    assert!(writer
        .reload()
        .await
        .unwrap()
        .metadata()
        .current_snapshot()
        .is_none());
    drop(claim);
    assert_eq!(
        markers::recover_once(catalog.as_ref(), &ident(), std::time::Duration::ZERO)
            .await
            .unwrap()
            .0,
        1
    );
    assert_eq!(row_count(catalog.as_ref(), &ident()).await, 2);
}
