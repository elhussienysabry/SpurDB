// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "duckdb-engine")]

mod support;
use support::flush_and_publish;

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::Catalog;
use spurdb::common::catalog::{ensure_namespace, memory_catalog};
use spurdb::writer::convert::convert;
use spurdb::writer::otlp::Span;
use support::TestIcebergWriter;

const NS: &str = "spurdb";
// A differently named physical table must still be exposed as `traces`.
const TABLE: &str = "traces";

fn tempdir_path(tag: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("read-{tag}-{}", std::process::id()))
}

fn tempdir(tag: &str) -> std::path::PathBuf {
    let d = tempdir_path(tag);
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("create temp dir");
    d
}

async fn table(tag: &str, rows: &[&str]) -> (TestIcebergWriter, Arc<dyn Catalog>) {
    let named: Vec<_> = rows.iter().map(|s| (*s, "llm-call")).collect();
    table_named(tag, &named).await
}

async fn table_named(tag: &str, rows: &[(&str, &str)]) -> (TestIcebergWriter, Arc<dyn Catalog>) {
    let warehouse = format!("file://{}", tempdir(tag).display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        std::time::Duration::ZERO,
    )
    .await
    .expect("sink");
    if !rows.is_empty() {
        let mut recs = Vec::new();
        for (i, (span_id, name)) in rows.iter().enumerate() {
            let s = Span {
                trace_id: "t1".into(),
                span_id: (*span_id).into(),
                name: (*name).into(),
                start_time_unix_nano: 1_770_757_802_596_000_000,
                end_time_unix_nano: 1_770_757_803_796_000_000,
                resource_attributes: Arc::new(Default::default()),
                ..Default::default()
            };
            let c = convert(&s, 1_000 + i as i64);
            recs.push(c.record);
        }
        sink.append(&recs).expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    (sink, catalog)
}

async fn metadata_location(sink: &TestIcebergWriter) -> String {
    sink.reload()
        .await
        .expect("reload")
        .metadata_location()
        .expect("has metadata")
        .to_string()
}

fn duckdb_count(metadata: &str) -> duckdb::Result<i64> {
    let conn = duckdb::Connection::open_in_memory()?;
    conn.execute_batch("INSTALL iceberg; LOAD iceberg;")?;
    conn.query_row(
        &format!("SELECT count(*) FROM iceberg_scan('{metadata}')"),
        [],
        |r| r.get(0),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn duckdb_reads_a_table_our_sink_wrote() {
    let (sink, _) = table("gate", &["s1", "s2", "s3"]).await;
    let loc = metadata_location(&sink).await;
    assert_eq!(duckdb_count(&loc).expect("duckdb reads our metadata"), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn duckdb_reads_a_table_with_no_snapshot() {
    let (sink, _) = table("gate-empty", &[]).await;
    let loc = metadata_location(&sink).await;
    assert_eq!(
        duckdb_count(&loc).expect("an unflushed table is empty, not an error"),
        0
    );
}

use futures::TryStreamExt;
use iceberg::{NamespaceIdent, TableIdent};
use spurdb::query_service::{duckdb_engine::DuckDbEngine, QueryEngine};

fn ident() -> TableIdent {
    TableIdent::new(NamespaceIdent::new(NS.into()), TABLE.into())
}

async fn rows(engine: &dyn QueryEngine, sql: &str) -> usize {
    let batches: Vec<_> = engine
        .query(sql)
        .await
        .expect("query")
        .batches
        .try_collect()
        .await
        .expect("stream");
    batches.iter().map(|b| b.num_rows()).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_exposes_traces_over_a_differently_named_iceberg_table() {
    let (_sink, catalog) = table("engine", &["s1", "s2"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_schema_matches_the_query_without_rows() {
    let (_sink, catalog) = table("engine-schema", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let schema = engine
        .schema("SELECT span_id, written_at FROM traces")
        .await
        .expect("schema");
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["span_id", "written_at"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_sees_a_commit_made_after_it_started() {
    let (mut sink, catalog) = table("engine-fresh", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 1);
    let c = convert(
        &Span {
            trace_id: "t1".into(),
            span_id: "s2".into(),
            resource_attributes: Arc::new(Default::default()),
            ..Default::default()
        },
        2_000,
    );
    sink.append(&[c.record]).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while rows(&engine, "SELECT * FROM traces").await != 2 {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("background refresh must publish the new snapshot");
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_on_an_unflushed_table_returns_no_rows() {
    let (_sink, catalog) = table("engine-empty", &[]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_cannot_touch_the_local_filesystem() {
    let (_sink, catalog) = table("engine-fs", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    for sql in [
        "SELECT * FROM read_csv('/etc/passwd')",
        "COPY (SELECT 1) TO '/tmp/spurdb-read-escape.csv'",
    ] {
        let res = match engine.query(sql).await {
            Ok(r) => r.batches.try_collect::<Vec<_>>().await.map(|_| ()),
            Err(e) => Err(e),
        };
        assert!(res.is_err(), "defence in depth must refuse: {sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_column_is_an_invalid_query_in_neutral_words() {
    use spurdb::query_service::ReadError;
    let (_sink, catalog) = table("engine-err", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let err = match engine.query("SELECT no_such_column FROM traces").await {
        Err(e) => e,
        Ok(_) => panic!("must fail"),
    };
    let ReadError::InvalidQuery(msg) = err else {
        panic!("want InvalidQuery, got {err:?}")
    };
    assert!(msg.contains("no_such_column"), "{msg}");
    assert!(
        !msg.to_lowercase().contains("duckdb") && !msg.contains("Binder Error"),
        "{msg}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_stream_stops_the_query() {
    use futures::StreamExt;
    let (_sink, catalog) = table("engine-drop", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let mut s = engine
        .query("SELECT * FROM range(1000000000)")
        .await
        .expect("query")
        .batches;
    s.next().await.expect("one batch").expect("ok");
    drop(s);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while engine.active_queries() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "query kept running after the client left"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

fn parquet_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).expect("read dir").flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(parquet_files(&p));
        } else if p.extension().is_some_and(|x| x == "parquet") {
            out.push(p);
        }
    }
    out
}

fn client_text(e: &spurdb::query_service::ReadError) -> Option<String> {
    use spurdb::query_service::ReadError;
    match e {
        ReadError::Internal(_) => None,
        other => Some(other.to_string()),
    }
}

async fn query_err(engine: &dyn QueryEngine, sql: &str) -> spurdb::query_service::ReadError {
    match engine.query(sql).await {
        Ok(r) => r
            .batches
            .try_collect::<Vec<_>>()
            .await
            .expect_err(&format!("must fail: {sql}")),
        Err(e) => e,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_storage_fault_is_internal_and_names_no_path() {
    use spurdb::query_service::ReadError;
    let (_sink, catalog) = table("engine-corrupt", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let root = tempdir_path("engine-corrupt");
    let files = parquet_files(&root);
    assert!(!files.is_empty());
    for f in &files {
        std::fs::write(f, b"not parquet").expect("corrupt");
    }
    let err = query_err(&engine, "SELECT * FROM traces").await;
    assert!(matches!(err, ReadError::Internal(_)), "{err:?}");
    // read_parquet reads the footer at prepare, so this is a bind-time error.
    let sql = format!("SELECT * FROM read_parquet('{}')", files[0].display());
    let err = query_err(&engine, &sql).await;
    let root = root.display().to_string();
    assert!(
        client_text(&err).is_none_or(|t| !t.contains(&root)),
        "leaked: {err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bind_error_naming_the_engine_or_the_table_path_is_not_sent() {
    let (_sink, catalog) = table("engine-leak", &["s1"]).await;
    let root = tempdir_path("engine-leak");
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let root = root.display().to_string();
    for sql in [
        "SELECT * FROM duckdb_setting()".to_string(),
        format!(
            "SELECT * FROM iceberg_scan('file://{root}/spurdb/traces/metadata/nope.metadata.json')"
        ),
        format!("SELECT * FROM read_parquet('{root}/spurdb/traces/data/nope.parquet')"),
    ] {
        let err = query_err(&engine, &sql).await;
        if let Some(text) = client_text(&err) {
            assert!(
                !text.to_lowercase().contains("duckdb") && !text.contains(&root),
                "{sql} leaked: {text}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disconnect_before_the_first_batch_stops_the_query() {
    use futures::StreamExt;
    let (_sink, catalog) = table("engine-cancel", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let first = tokio::time::timeout(std::time::Duration::from_millis(300), async {
        let mut s = engine
            .query("SELECT count(*) FROM range(10000000000)")
            .await
            .expect("query")
            .batches;
        s.next().await
    })
    .await;
    assert!(
        first.is_err(),
        "the aggregate must still be running: {first:?}"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while engine.active_queries() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "aggregate kept running after the client left"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

use spurdb::query_service::duckdb_engine::Source;

fn span(span_id: &str) -> Span {
    Span {
        trace_id: "t1".into(),
        span_id: span_id.into(),
        name: "llm-call".into(),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        end_time_unix_nano: 1_770_757_803_796_000_000,
        resource_attributes: Arc::new(Default::default()),
        ..Default::default()
    }
}

fn flush_parquet(dir: &std::path::Path, rows: &[&str]) {
    use spurdb::writer::arrow_batch::ColumnWriter;
    use support::TestParquetWriter;
    let mut w = ColumnWriter::new(spurdb::common::schema::SchemaVersion::V1);
    for (i, span_id) in rows.iter().enumerate() {
        let c = convert(&span(span_id), 1_000 + i as i64);
        for (k, v) in c.record.columns.iter() {
            w.set(k, v);
        }
        w.end_row();
    }
    let tb = w.finish().expect("finish").expect("rows");
    let mut sink = TestParquetWriter::new(dir);
    sink.append_batches(&[tb]).expect("append");
    sink.flush().expect("flush");
}

fn parquet_dir(tag: &str, rows: &[&str]) -> std::path::PathBuf {
    let dir = tempdir(tag);
    flush_parquet(&dir, rows);
    dir
}

async fn parquet_engine(dir: &std::path::Path) -> DuckDbEngine {
    // The table directory, as the test writer lays it out.
    let table = dir.join("traces");
    std::fs::create_dir_all(&table).expect("table dir");
    DuckDbEngine::new(Source::Parquet {
        location: table.display().to_string(),
    })
    .await
    .expect("engine")
}

fn flush_versions(dir: &std::path::Path, versions: &[(&str, i64, &str)]) {
    use spurdb::writer::arrow_batch::ColumnWriter;
    use support::TestParquetWriter;
    let mut w = ColumnWriter::new(spurdb::common::schema::SchemaVersion::V1);
    for (span_id, ts, name) in versions {
        let mut sp = span(span_id);
        sp.name = (*name).into();
        let c = convert(&sp, *ts);
        for (k, v) in c.record.columns.iter() {
            w.set(k, v);
        }
        w.end_row();
    }
    let tb = w.finish().expect("finish").expect("rows");
    let mut sink = TestParquetWriter::new(dir);
    sink.append_batches(&[tb]).expect("append");
    sink.flush().expect("flush");
}

async fn pairs(engine: &dyn QueryEngine, sql: &str) -> Vec<(String, String)> {
    use arrow::util::display::array_value_to_string;
    let batches: Vec<_> = engine
        .query(sql)
        .await
        .expect("query")
        .batches
        .try_collect()
        .await
        .expect("stream");
    let mut out = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            out.push((
                array_value_to_string(b.column(0), i).unwrap(),
                array_value_to_string(b.column(1), i).unwrap(),
            ));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_returns_all_written_versions() {
    let dir = tempdir("pq-versions");
    // Neither first nor last wins for both keys.
    flush_versions(&dir, &[("s1", 2_000, "new"), ("s3", 1_000, "old")]);
    flush_versions(&dir, &[("s1", 1_000, "old"), ("s3", 3_000, "new")]);
    flush_versions(&dir, &[("s2", 1_500, "only")]);
    let engine = parquet_engine(&dir).await;
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 5);
    assert_eq!(
        pairs(
            &engine,
            "SELECT span_id, name FROM traces ORDER BY span_id, written_at"
        )
        .await,
        [
            ("s1".into(), "old".into()),
            ("s1".into(), "new".into()),
            ("s2".into(), "only".into()),
            ("s3".into(), "old".into()),
            ("s3".into(), "new".into()),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_scans_every_date_directory_and_hides_the_partition_column() {
    use spurdb::writer::arrow_batch::ColumnWriter;
    use support::TestParquetWriter;
    const NEXT_DAY_NS: u64 = 1_770_768_000_000_000_000 + 5_000_000_000;
    let dir = tempdir("pq-versions-days");
    for (ts, name, start_ns) in [
        (2_000, "new", 1_770_767_999_000_000_000_u64),
        (1_000, "old", NEXT_DAY_NS),
    ] {
        let mut sp = span("s1");
        sp.name = name.into();
        sp.start_time_unix_nano = start_ns;
        sp.end_time_unix_nano = start_ns + 1_000_000;
        let c = convert(&sp, ts);
        let mut w = ColumnWriter::new(spurdb::common::schema::SchemaVersion::V1);
        for (k, v) in c.record.columns.iter() {
            w.set(k, v);
        }
        w.end_row();
        let tb = w.finish().expect("finish").expect("rows");
        let mut sink = TestParquetWriter::new(&dir);
        sink.append_batches(&[tb]).expect("append");
        sink.flush().expect("flush");
    }
    assert_eq!(
        std::fs::read_dir(dir.join("traces"))
            .unwrap()
            .flatten()
            .count(),
        2,
        "the two versions must sit in different date directories"
    );
    let engine = parquet_engine(&dir).await;
    assert_eq!(
        pairs(&engine, "SELECT span_id, name FROM traces ORDER BY name").await,
        [("s1".into(), "new".into()), ("s1".into(), "old".into())]
    );
    let schema = engine.schema("SELECT * FROM traces").await.expect("schema");
    assert!(schema.field_with_name("date").is_err(), "{schema:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_empty_prefix_is_zero_rows() {
    let dir = tempdir("pq-empty-versions");
    let engine = parquet_engine(&dir).await;
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn trace_id_bloom_filter_skips_non_matching_row_groups() {
    use arrow::array::{ArrayRef, StringArray};
    use arrow::record_batch::RecordBatch;
    use parquet::basic::Compression;
    use std::sync::Arc;

    let dir = tempdir("pq-bloom");
    std::fs::create_dir_all(dir.join("traces")).expect("table dir");
    let trace_id: ArrayRef = Arc::new(StringArray::from(vec!["t1", "t2", "t3", "t4"]));
    let span_id: ArrayRef = Arc::new(StringArray::from(vec!["s1", "s2", "s3", "s4"]));
    let batch = RecordBatch::try_from_iter([("trace_id", trace_id), ("span_id", span_id)]).unwrap();
    let properties = spurdb::writer::parquet::trace_writer_properties(
        Compression::UNCOMPRESSED,
        spurdb::common::schema::SchemaVersion::V1,
        true,
    )
    .into_builder()
    .set_max_row_group_row_count(Some(2))
    .build();
    let bytes = spurdb::writer::parquet::encode_with(&[batch], properties).unwrap();
    let file = dir.join("traces").join("bloom.parquet");
    std::fs::write(&file, bytes).expect("write parquet");

    let conn = duckdb::Connection::open_in_memory().unwrap();
    let mut statement = conn
        .prepare(&format!(
            "SELECT row_group_id, bloom_filter_excludes \
             FROM parquet_bloom_probe('{}', 'trace_id', 't2')",
            file.display()
        ))
        .unwrap();
    let probes: Vec<(i32, bool)> = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(probes, [(0, false), (1, true)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_source_streams_the_prefix() {
    let dir = parquet_dir("pq", &["s1", "s2"]);
    let engine = parquet_engine(&dir).await;
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_source_sees_a_flush_made_after_it_started() {
    let dir = parquet_dir("pq-fresh", &["s1"]);
    let engine = parquet_engine(&dir).await;
    flush_parquet(&dir, &["s2"]);
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_prefix_is_zero_rows_with_the_schema() {
    let dir = tempdir("pq-empty");
    let engine = parquet_engine(&dir).await;
    let res = engine.query("SELECT * FROM traces").await.unwrap();
    assert_eq!(
        res.schema.fields().len(),
        spurdb::common::schema::v1().len() + DERIVED.len()
    );
    assert_eq!(res.batches.try_collect::<Vec<_>>().await.unwrap().len(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_prefix_fills_once_a_flush_lands() {
    let dir = tempdir("pq-fill");
    let engine = parquet_engine(&dir).await;
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 0);
    flush_parquet(&dir, &["s1"]);
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 1);
}

const DERIVED: [&str; 4] = ["usage_input", "usage_output", "usage_total", "cost_total"];

fn describe(conn: &duckdb::Connection, relation: &str) -> Vec<(String, String)> {
    let mut stmt = conn.prepare(&format!("DESCRIBE {relation}")).unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

async fn engine_describe(engine: &DuckDbEngine) -> Vec<(String, String)> {
    use arrow::array::{Array, StringArray};
    let batches: Vec<_> = engine
        .query("DESCRIBE traces")
        .await
        .expect("describe")
        .batches
        .try_collect()
        .await
        .expect("stream");
    let mut out = Vec::new();
    for b in &batches {
        let col = |i: usize| {
            arrow::compute::cast(b.column(i), &arrow::datatypes::DataType::Utf8).unwrap()
        };
        let (names, types) = (col(0), col(1));
        let names = names.as_any().downcast_ref::<StringArray>().unwrap();
        let types = types.as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..names.len() {
            out.push((names.value(i).to_string(), types.value(i).to_string()));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn the_empty_view_matches_a_real_file() {
    let empty = tempdir("pq-describe-empty");
    let engine = parquet_engine(&empty).await;
    let schema = engine.schema("SELECT * FROM traces").await.expect("schema");
    let full = parquet_dir("pq-describe", &["s1"]);
    let file = parquet_files(&full).pop().expect("a file");
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let want = describe(
        &conn,
        &format!(
            "SELECT * FROM read_parquet('{}', hive_partitioning = false)",
            file.display()
        ),
    );
    assert_eq!(want.len(), spurdb::common::schema::v1().len());
    let mut want = want;
    want.extend(
        DERIVED
            .iter()
            .map(|n| (n.to_string(), "DOUBLE".to_string())),
    );
    assert_eq!(engine_describe(&engine).await, want);
    let full_engine = parquet_engine(&full).await;
    let real = full_engine
        .schema("SELECT * FROM traces")
        .await
        .expect("schema");
    assert_eq!(schema, real);
    let documented: Vec<(&str, &str)> = include_str!("../docs/storage-and-data-models.md")
        .split_once("## Query Schema\n")
        .unwrap()
        .1
        .split("\n## ")
        .next()
        .unwrap()
        .lines()
        .filter_map(|line| {
            let (name, rest) = line.strip_prefix("| `")?.split_once('`')?;
            let ty = rest.strip_prefix(" | ")?.split(" |").next()?;
            Some((name, ty))
        })
        .collect();
    let actual = &real.fields()[spurdb::common::schema::v1().len()..];
    assert_eq!(documented.len(), actual.len());
    for ((name, ty), field) in documented.iter().zip(actual) {
        assert_eq!(*name, field.name());
        assert_eq!(*ty, "double");
        assert_eq!(field.data_type(), &arrow::datatypes::DataType::Float64);
        assert!(field.is_nullable());
    }
    assert_eq!(
        real.fields()
            .iter()
            .rev()
            .take(4)
            .map(|f| f.name().as_str())
            .rev()
            .collect::<Vec<_>>(),
        DERIVED
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sibling_prefix_is_not_readable() {
    let x = parquet_dir("pq-sib", &["s1"]);
    let other = parquet_dir("pq-sib-other", &["s2"]);
    let engine = parquet_engine(&x).await;
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 1);
    let sql = format!(
        "SELECT * FROM read_parquet('{}/*.parquet')",
        other.display()
    );
    let err = query_err(&engine, &sql).await;
    assert!(
        matches!(&err, ReadError::Internal(d) if d.contains("Permission")),
        "refused by the access check, not by some other failure: {err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_file_missing_a_column_fails_the_query() {
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    let dir = parquet_dir("pq-drift", &["s1"]);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "trace_id",
        DataType::Utf8,
        true,
    )]));
    let batch = arrow::record_batch::RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec!["t1"]))],
    )
    .unwrap();
    let bytes =
        spurdb::writer::parquet::encode(&[batch], parquet::basic::Compression::UNCOMPRESSED)
            .unwrap();
    let real = parquet_files(&dir).pop().expect("a file");
    std::fs::write(
        real.parent().unwrap().join("traces-zzz-0000000000.parquet"),
        bytes,
    )
    .unwrap();
    let engine = parquet_engine(&dir).await;
    query_err(&engine, "SELECT * FROM traces").await;
}

/// `union_by_name = false`: the first file in glob order sets the columns.
#[tokio::test(flavor = "multi_thread")]
async fn an_extra_column_in_a_later_file_is_dropped_and_glob_order_decides() {
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let dir = parquet_dir("pq-extra", &["s1"]);
    let real = parquet_files(&dir).pop().expect("a file");
    let base = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&real).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut fields: Vec<_> = base.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("extra", DataType::Utf8, true)));
    let mut cols: Vec<ArrayRef> = base.columns().to_vec();
    cols.push(Arc::new(StringArray::from(vec!["x"])));
    let wide =
        arrow::record_batch::RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    let bytes = spurdb::writer::parquet::encode(&[wide], parquet::basic::Compression::UNCOMPRESSED)
        .unwrap();
    let later = real.parent().unwrap().join("traces-zzz-0000000000.parquet");
    std::fs::write(&later, &bytes).unwrap();
    let engine = parquet_engine(&dir).await;
    let schema = engine.schema("SELECT * FROM traces").await.expect("schema");
    assert!(schema.field_with_name("extra").is_err(), "{schema:?}");
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 2);
    assert!(matches!(
        query_err(&engine, "SELECT extra FROM traces").await,
        ReadError::InvalidQuery(_)
    ));
    std::fs::rename(
        &later,
        real.parent().unwrap().join("traces--0000000000.parquet"),
    )
    .unwrap();
    query_err(&engine, "SELECT * FROM traces").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stray_tmp_file_does_not_break_a_read() {
    let dir = parquet_dir("pq-tmp", &["s1"]);
    let real = parquet_files(&dir).pop().expect("a file");
    let torn = real
        .parent()
        .unwrap()
        .join("traces-crashed-0000000009.parquet.tmp");
    std::fs::write(&torn, b"PAR1 torn").unwrap();
    let engine = parquet_engine(&dir).await;
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parquet_bind_error_naming_the_prefix_is_not_sent() {
    let dir = parquet_dir("pq-leak", &["s1"]);
    let engine = parquet_engine(&dir).await;
    let root = dir.display().to_string();
    for sql in [
        format!("SELECT * FROM read_parquet('{root}/nope.parquet')"),
        format!("SELECT * FROM read_parquet('file://{root}/nope.parquet')"),
    ] {
        if let Some(text) = client_text(&query_err(&engine, &sql).await) {
            assert!(!text.contains(&root), "{sql} leaked: {text}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_local_prefix_fails_at_startup() {
    let dir = tempdir("pq-missing").join("absent");
    let res = DuckDbEngine::new(Source::Parquet {
        location: dir.display().to_string(),
    })
    .await;
    assert!(res.is_err());
}

use arrow_flight::error::FlightError;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::{ProstMessageExt, TicketStatementQuery};
use arrow_flight::Ticket;
use prost::Message;
use spurdb::query_service::execution_limits::{self, Gate, LimitError, Limits};
use spurdb::query_service::flight_sql_service::ReadService;

type Client = FlightSqlServiceClient<tonic::transport::Channel>;
type Batches = Vec<arrow::record_batch::RecordBatch>;

async fn serve(tag: &str) -> String {
    serve_with(tag, Limits::default()).await
}

async fn serve_with(tag: &str, limits: Limits) -> String {
    serve_engine(iceberg_engine(tag).await, limits).await
}

async fn iceberg_engine(tag: &str) -> DuckDbEngine {
    let (sink, catalog) = table(tag, &["s1", "s2", "s3"]).await;
    std::mem::forget(sink);
    DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine")
}

async fn serve_engine(engine: impl QueryEngine + 'static, limits: Limits) -> String {
    let engine = Arc::new(engine);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ReadService::new(engine, limits).into_server())
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    format!("http://{addr}")
}

async fn client(url: &str, user: &str, pass: &str) -> Result<Client, FlightError> {
    let ch = tonic::transport::Endpoint::from_shared(url.to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut c = FlightSqlServiceClient::new(ch);
    c.handshake(user, pass).await?;
    Ok(c)
}

async fn run(c: &mut Client, sql: &str) -> Result<Batches, FlightError> {
    let info = c.execute(sql.to_string(), None).await?;
    let mut out = Vec::new();
    for ep in info.endpoint {
        let stream = c.do_get(ep.ticket.unwrap()).await?;
        out.extend(stream.try_collect::<Vec<_>>().await?);
    }
    Ok(out)
}

fn count(b: &[arrow::record_batch::RecordBatch]) -> usize {
    b.iter().map(|b| b.num_rows()).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn flight_sql_returns_every_row_to_every_caller() {
    let url = serve("flight-scope").await;
    for (user, pass) in [("pk1", "sk1"), ("pk2", "sk2")] {
        let mut c = client(&url, user, pass).await.expect("handshake");
        assert_eq!(
            count(&run(&mut c, "SELECT * FROM traces").await.unwrap()),
            3,
            "{user}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn flight_sql_needs_no_credentials() {
    let url = serve("flight-auth").await;
    let ch = tonic::transport::Endpoint::from_shared(url.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    // No handshake and no Authorization header.
    let mut bare = FlightSqlServiceClient::new(ch);
    assert_eq!(
        count(&run(&mut bare, "SELECT * FROM traces").await.unwrap()),
        3
    );
    // Clients configured with any username and password still connect.
    let mut c = client(&url, "anyone", "anything").await.expect("handshake");
    assert_eq!(
        count(&run(&mut c, "SELECT * FROM traces").await.unwrap()),
        3
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn flight_sql_rejects_a_non_select() {
    let url = serve("flight-reject").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let err = run(&mut c, "COPY traces TO '/tmp/x.csv'")
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("InvalidArgument") || err.to_string().contains("rejected"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forged_ticket_is_validated_at_do_get() {
    let url = serve("flight-ticket").await;
    let mut c = client(&url, "pk2", "sk2").await.expect("auth");
    let forged = |sql: &str| Ticket {
        ticket: TicketStatementQuery {
            statement_handle: sql.as_bytes().to_vec().into(),
        }
        .as_any()
        .encode_to_vec()
        .into(),
    };
    let s = c
        .do_get(forged("SELECT * FROM traces"))
        .await
        .expect("do_get");
    assert_eq!(
        count(&s.try_collect::<Vec<_>>().await.unwrap()),
        3,
        "DoGet runs the validated query"
    );
    let bad = c
        .do_get(forged("SELECT * FROM read_csv('/etc/passwd')"))
        .await;
    let bad = match bad {
        Ok(s) => s
            .try_collect::<Vec<_>>()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    assert!(
        bad.is_err(),
        "a ticket is client bytes and must be re-validated"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_still_carries_its_schema() {
    use futures::StreamExt;
    let url = serve("flight-empty").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let info = c
        .execute("SELECT * FROM traces WHERE false".into(), None)
        .await
        .expect("execute");
    let ticket = info.endpoint[0].ticket.clone().expect("ticket");
    let mut s = c.do_get(ticket).await.expect("do_get");
    while let Some(b) = s.next().await {
        assert_eq!(b.expect("batch").num_rows(), 0);
    }
    let schema = s
        .schema()
        .expect("DoGet must send a schema even with no batches");
    assert!(!schema.fields().is_empty());
}

/// Manual: needs `pip install adbc-driver-flightsql pyarrow`; run with `--ignored`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn adbc_python_client() {
    let url = serve("flight-adbc").await.replace("http://", "grpc://");
    let script = format!(
        r#"
import adbc_driver_flightsql.dbapi as f
with f.connect("{url}", db_kwargs={{"username": "pk1", "password": "sk1"}}) as c, c.cursor() as cur:
    cur.execute("SELECT count(*) AS n FROM traces")
    assert cur.fetchone()[0] == 2
print("adbc ok")
"#
    );
    let out = tokio::process::Command::new("python3")
        .arg("-c")
        .arg(script)
        .output()
        .await
        .expect("python3");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

use spurdb::query_service::sql_policy::validate_and_scope;
use spurdb::query_service::ReadError;

async fn scoped(engine: &dyn QueryEngine, sql: &str) -> Result<Batches, ReadError> {
    let sql = validate_and_scope(sql)?;
    engine.query(&sql).await?.batches.try_collect().await
}

#[tokio::test(flavor = "multi_thread")]
async fn time_functions_and_intervals_run() {
    let (_sink, catalog) = table("engine-time", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let recent =
        |i: &str| format!("SELECT * FROM traces WHERE start_time > now() - INTERVAL '{i}'");
    for (sql, want) in [
        ("SELECT current_date FROM traces".to_string(), 1),
        ("SELECT date_trunc('day', now()) FROM traces".to_string(), 1),
        ("SELECT EXTRACT(hour FROM now()) FROM traces".to_string(), 1),
        (recent("1 hour"), 0),
        (recent("3650 days"), 1),
    ] {
        let got = scoped(&engine, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(count(&got), want, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn now_interval_prunes_files_that_cannot_match() {
    let root = tempdir("engine-now-prune");
    let warehouse = format!("file://{}", root.display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        std::time::Duration::ZERO,
    )
    .await
    .expect("sink");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let day = 86_400_000_000_000u64;
    for (i, start) in [now - 2 * day, now - 3_600_000_000_000]
        .into_iter()
        .enumerate()
    {
        let s = Span {
            trace_id: "t1".into(),
            span_id: format!("s{i}"),
            name: "llm-call".into(),
            start_time_unix_nano: start,
            end_time_unix_nano: start + 1_000_000,
            resource_attributes: Arc::new(Default::default()),
            ..Default::default()
        };
        sink.append(&[convert(&s, 1_000 + i as i64).record])
            .expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    let engine = DuckDbEngine::iceberg(Arc::clone(&catalog), ident())
        .await
        .expect("engine");

    let mut by_dir: HashMap<std::path::PathBuf, Vec<std::path::PathBuf>> = HashMap::new();
    for file in parquet_files(&root) {
        by_dir
            .entry(file.parent().unwrap().to_path_buf())
            .or_default()
            .push(file);
    }
    assert_eq!(by_dir.len(), 2, "one file per day partition");
    let mut dirs: Vec<_> = by_dir.keys().cloned().collect();
    dirs.sort();
    let old = by_dir.remove(&dirs[0]).expect("the older partition");
    let hidden: Vec<_> = old
        .iter()
        .map(|path| {
            let hidden = path.with_extension("hidden");
            std::fs::rename(path, &hidden).expect("hide the excluded file");
            hidden
        })
        .collect();

    for sql in [
        "SELECT * FROM traces WHERE start_time > now() - INTERVAL '1 day'".to_string(),
        "SELECT * FROM traces WHERE start_time > current_timestamp - INTERVAL '1 day'".to_string(),
    ] {
        let got = scoped(&engine, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(count(&got), 1, "{sql}");
    }
    let cutoff = chrono::DateTime::from_timestamp_micros((now as i64 - day as i64) / 1_000)
        .unwrap()
        .format("%Y-%m-%d %H:%M:%S%.6f");
    let literal = format!("SELECT * FROM traces WHERE start_time > TIMESTAMP '{cutoff}'");
    let got = scoped(&engine, &literal)
        .await
        .unwrap_or_else(|e| panic!("{literal}: {e:?}"));
    assert_eq!(count(&got), 1, "{literal}");

    for (original, hidden) in old.iter().zip(&hidden) {
        std::fs::rename(hidden, original).expect("restore");
    }
    std::fs::remove_dir_all(root).expect("clean up");
}

/// Only fails on a non-UTC host: `TZ=America/Los_Angeles cargo test ...`.
#[tokio::test(flavor = "multi_thread")]
async fn query_connections_run_in_utc() {
    use arrow::array::AsArray;
    let (_sink, catalog) = table("engine-tz", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let res = engine
        .query("SELECT current_setting('TimeZone')::VARCHAR AS tz")
        .await
        .expect("query");
    let batches: Vec<_> = res.batches.try_collect().await.expect("stream");
    assert_eq!(batches[0].column(0).as_string::<i32>().value(0), "UTC");
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_reports_duplicate_names_as_the_stream_carries_them() {
    let (_sink, catalog) = table("engine-dup", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let names = |s: &arrow::datatypes::Schema| -> Vec<String> {
        s.fields().iter().map(|f| f.name().clone()).collect()
    };
    for sql in [
        "SELECT 1 AS a, 2 AS a FROM traces",
        "SELECT span_id AS a FROM traces ORDER BY a LIMIT 1",
        "WITH x AS (SELECT span_id FROM traces) SELECT * FROM x UNION ALL SELECT 'y'",
    ] {
        let sql = validate_and_scope(sql).unwrap();
        let planned = engine.schema(&sql).await.expect("schema");
        let streamed = engine.query(&sql).await.expect("query").schema;
        assert_eq!(planned, streamed, "{sql}");
    }
    let sql = validate_and_scope("SELECT 1 AS a, 2 AS a FROM traces").unwrap();
    assert_eq!(names(&engine.schema(&sql).await.unwrap()), ["a", "a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bind_error_carries_no_rewritten_sql_and_is_capped() {
    let (_sink, catalog) = table("engine-errtext", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    for sql in [
        "SELECT no_such_column FROM traces",
        "SELECT span_id - true FROM traces",
    ] {
        let scoped_sql = validate_and_scope(sql).unwrap();
        for err in [
            engine.schema(&scoped_sql).await.expect_err(sql),
            query_err(&engine, &scoped_sql).await,
        ] {
            let ReadError::InvalidQuery(msg) = &err else {
                panic!("{sql}: want InvalidQuery, got {err:?}")
            };
            assert!(
                !msg.contains("LINE ") && !msg.contains("LIMIT 0"),
                "{sql} leaked: {msg}"
            );
            assert!(msg.chars().count() <= 300, "{sql}: {} chars", msg.len());
        }
    }
}

use arrow_flight::sql::{
    ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult, CommandGetTables,
    CommandPreparedStatementQuery, SqlInfo,
};
use arrow_flight::{Action, FlightDescriptor, FlightInfo, IpcMessage};

fn authed<T>(c: &Client, msg: T) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    let token = c.token().expect("handshake sets a token");
    req.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    req
}

async fn prepare_raw(c: &mut Client, sql: &str) -> ActionCreatePreparedStatementResult {
    let action = Action {
        r#type: "CreatePreparedStatement".into(),
        body: ActionCreatePreparedStatementRequest {
            query: sql.into(),
            transaction_id: None,
        }
        .as_any()
        .encode_to_vec()
        .into(),
    };
    let mut s = c.do_action(action).await.expect("prepare");
    let body = s.message().await.unwrap().expect("one result").body;
    arrow_flight::sql::Any::decode(body)
        .unwrap()
        .unpack()
        .unwrap()
        .expect("a prepare result")
}

async fn prepared_info(c: &mut Client, handle: &[u8]) -> Result<FlightInfo, tonic::Status> {
    let cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: handle.to_vec().into(),
    };
    let req = authed(c, FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec()));
    c.inner_mut()
        .get_flight_info(req)
        .await
        .map(|r| r.into_inner())
}

async fn fetch(c: &mut Client, info: FlightInfo) -> Batches {
    let mut out = Vec::new();
    for ep in info.endpoint {
        let s = c.do_get(ep.ticket.unwrap()).await.expect("do_get");
        out.extend(s.try_collect::<Vec<_>>().await.expect("stream"));
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_statement_round_trip() {
    let url = serve("flight-prep").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let mut ps = c
        .prepare("SELECT span_id FROM traces".into(), None)
        .await
        .expect("prepare");
    let names: Vec<_> = ps
        .dataset_schema()
        .unwrap()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["span_id"]);
    assert!(ps.parameter_schema().unwrap().fields().is_empty());
    let info = ps.execute().await.expect("execute");
    let got = fetch(&mut c, info).await;
    let mut ids: Vec<String> = got
        .iter()
        .flat_map(|b| {
            use arrow::array::AsArray;
            let col = arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
            col.as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, ["s1", "s2", "s3"]);
    ps.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forged_prepared_handle_is_validated() {
    let url = serve("flight-prep-forged").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    for sql in [
        "COPY traces TO '/tmp/spurdb-forged.csv'",
        "SELECT * FROM read_csv('/etc/passwd')",
    ] {
        let err = prepared_info(&mut c, sql.as_bytes()).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "{sql}: {err}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn query_parameters_are_rejected() {
    let url = serve("flight-prep-params").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let mut ps = c
        .prepare("SELECT * FROM traces".into(), None)
        .await
        .expect("prepare");
    let param = arrow::record_batch::RecordBatch::try_from_iter([(
        "p",
        Arc::new(arrow::array::Int64Array::from(vec![1])) as arrow::array::ArrayRef,
    )])
    .unwrap();
    ps.set_parameters(param).unwrap();
    let err = ps.execute().await.unwrap_err().to_string();
    assert!(err.contains("query parameters are not supported"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn get_tables_returns_traces_with_its_schema() {
    use arrow::array::{Array, AsArray};
    let url = serve("flight-tables").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let info = c
        .get_tables(CommandGetTables {
            include_schema: true,
            ..Default::default()
        })
        .await
        .expect("get_tables");
    let b = fetch(&mut c, info).await;
    assert_eq!(count(&b), 1);
    let b = &b[0];
    assert!(b.column(0).is_null(0) && b.column(1).is_null(0));
    assert_eq!(b.column(2).as_string::<i32>().value(0), "traces");
    let ipc = b.column(4).as_binary::<i32>().value(0).to_vec();
    let schema = arrow::datatypes::Schema::try_from(IpcMessage(ipc.into())).unwrap();
    assert!(schema.field_with_name("span_id").is_ok(), "{schema:?}");
}

async fn raw_do_get(c: &mut Client, ticket: Ticket) -> Vec<u8> {
    let req = authed(c, ticket);
    let s = c
        .inner_mut()
        .do_get(req)
        .await
        .expect("do_get")
        .into_inner();
    let frames: Vec<_> = s.try_collect().await.expect("stream");
    frames
        .iter()
        .flat_map(|f| [&f.data_header[..], &f.data_body[..]].concat())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_info_names_spurdb_and_no_metadata_names_the_engine() {
    let url = serve("flight-sqlinfo").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let info = c.get_sql_info(vec![]).await.expect("sql info");
    let b = fetch(&mut c, info).await;
    let names = b[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt32Array>()
        .unwrap();
    let values = b[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::UnionArray>()
        .unwrap();
    let row = (0..b[0].num_rows())
        .find(|&i| names.value(i) == SqlInfo::FlightSqlServerName as u32)
        .expect("server name present");
    let v = values.value(row);
    use arrow::array::AsArray;
    assert_eq!(v.as_string::<i32>().value(0), "spurdb");

    let mut bytes = Vec::new();
    let infos = [
        c.get_sql_info(vec![]).await.unwrap(),
        c.get_catalogs().await.unwrap(),
        c.get_db_schemas(Default::default()).await.unwrap(),
        c.get_table_types().await.unwrap(),
        c.get_tables(CommandGetTables {
            include_schema: true,
            ..Default::default()
        })
        .await
        .unwrap(),
    ];
    for info in infos {
        bytes.extend_from_slice(&info.schema);
        for ep in info.endpoint {
            bytes.extend(raw_do_get(&mut c, ep.ticket.unwrap()).await);
        }
    }
    bytes.extend_from_slice(
        &prepare_raw(&mut c, "SELECT * FROM traces")
            .await
            .dataset_schema,
    );
    let text = String::from_utf8_lossy(&bytes).to_lowercase();
    assert!(text.contains("spurdb"), "the scan must see the payload");
    assert!(!text.contains("duckdb"), "metadata names the engine");
}

/// Manual: needs `java` and `JDBC_JAR`; run with `--ignored`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn jdbc_client() {
    let jar = std::env::var("JDBC_JAR").expect("JDBC_JAR");
    let port = serve("flight-jdbc")
        .await
        .rsplit(':')
        .next()
        .unwrap()
        .to_string();
    let src = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("Probe.java");
    std::fs::write(
        &src,
        format!(
            r#"
import java.sql.*;
public class Probe {{
  public static void main(String[] a) throws Exception {{
    try (Connection c = DriverManager.getConnection(
        "jdbc:arrow-flight-sql://127.0.0.1:{port}?useEncryption=false", "pk1", "sk1")) {{
      DatabaseMetaData md = c.getMetaData();
      check(md.getDatabaseProductName().equals("spurdb"), "product " + md.getDatabaseProductName());
      System.out.println("version " + md.getDatabaseProductVersion() + " quote " + md.getIdentifierQuoteString() + " ro " + md.isReadOnly());
      try (ResultSet r = md.getCatalogs()) {{ check(!r.next(), "catalogs"); }}
      try (ResultSet r = md.getSchemas()) {{ check(!r.next(), "schemas"); }}
      try (ResultSet r = md.getTableTypes()) {{ check(r.next() && r.getString(1).equals("TABLE"), "types"); }}
      try (ResultSet r = md.getTables(null, null, "%", null)) {{
        check(r.next() && r.getString("TABLE_NAME").equals("traces") && r.getString("TABLE_CAT") == null, "tables");
      }}
      int cols = 0;
      try (ResultSet r = md.getColumns(null, null, "traces", "%")) {{ while (r.next()) cols++; }}
      check(cols > 0, "columns");
      try (Statement s = c.createStatement(); ResultSet r = s.executeQuery("SELECT count(*) AS n FROM traces")) {{
        check(r.next() && r.getLong(1) == 2, "statement count");
      }}
      try (Statement s = c.createStatement()) {{
        check(s.execute("SELECT span_id FROM traces"), "execute returns a result set");
      }}
      try (PreparedStatement p = c.prepareStatement("SELECT span_id FROM traces ORDER BY span_id"); ResultSet r = p.executeQuery()) {{
        check(r.next() && r.getString(1).equals("s1") && r.next() && !r.next(), "prepared");
      }}
      System.out.println("jdbc ok, " + cols + " columns");
    }}
  }}
  static void check(boolean ok, String what) {{ if (!ok) throw new AssertionError(what); }}
}}
"#
        ),
    )
    .unwrap();
    let out = tokio::process::Command::new("java")
        .args(["--add-opens=java.base/java.nio=ALL-UNNAMED", "-cp", &jar])
        .arg(&src)
        .output()
        .await
        .expect("java");
    println!("{}", String::from_utf8_lossy(&out.stdout));
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn slow_sql() -> String {
    let from: Vec<_> = (0..34).map(|i| format!("traces t{i}")).collect();
    format!("SELECT count(*) FROM {}", from.join(", "))
}

fn code(e: &FlightError) -> Option<tonic::Code> {
    match e {
        FlightError::Tonic(s) => Some(s.code()),
        _ => None,
    }
}

async fn until_idle(engine: &DuckDbEngine, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while engine.active_queries() > 0 {
        assert!(std::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

fn half_second() -> Limits {
    Limits {
        timeout: std::time::Duration::from_millis(500),
        max_rows: u64::MAX,
        ..Limits::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_aggregate_times_out_and_stops() {
    let (_sink, catalog) = table("limit-timeout", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    let gate = Gate::new(half_second());
    let query = engine.query("SELECT sum(sin(range)) FROM range(10000000000)");
    let res = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let result =
            execution_limits::run(query, gate.admit().expect("admit"), half_second()).await?;
        result.batches.try_collect::<Vec<_>>().await
    })
    .await
    .expect("the deadline must end the call");
    assert!(
        matches!(res, Err(ReadError::Limit(LimitError::TimedOut(_)))),
        "{:?}",
        res.map(|_| ())
    );
    assert_eq!(gate.in_use(), 0, "a timed-out query returns its permit");
    until_idle(&engine, "the aggregate kept running past its deadline").await;
}

#[tokio::test]
async fn a_streaming_scan_times_out_between_batches_and_stops() {
    use futures::StreamExt;
    let dir = tempdir("limit-timeout-scan");
    let engine = parquet_engine(&dir).await;
    let raw = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut stream = engine
            .query("SELECT * FROM range(10000000000)")
            .await
            .unwrap()
            .batches;
        let first = stream
            .next()
            .await
            .expect("first batch")
            .expect("scan succeeds");
        (first, stream)
    })
    .await
    .expect("scan starts producing batches");
    assert!(raw.0.num_rows() > 0);
    // Measure mid-stream cancellation independently of CI's query startup load.
    tokio::time::pause();
    let gate = Gate::new(half_second());
    let started = tokio::time::Instant::now().into_std();
    let ready = futures::stream::once(std::future::ready(Ok(raw.0)))
        .chain(raw.1)
        .boxed();
    let mut s =
        execution_limits::limit(ready, gate.admit().expect("admit"), half_second(), started);
    assert!(
        s.next()
            .await
            .expect("first limited batch")
            .unwrap()
            .num_rows()
            > 0
    );
    tokio::time::advance(half_second().timeout).await;
    let terminal = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match s.next().await {
                Some(Ok(_)) => {}
                other => break other,
            }
        }
    })
    .await
    .expect("the deadline must end the stream");
    tokio::time::resume();
    assert!(
        matches!(
            terminal,
            Some(Err(ReadError::Limit(LimitError::TimedOut(_))))
        ),
        "{terminal:?}"
    );
    assert_eq!(
        gate.in_use(),
        0,
        "an ended stream returns its permit before it is dropped"
    );
    until_idle(&engine, "the scan kept running past its deadline").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_query_over_flight_is_a_deadline_exceeded() {
    let limits = Limits {
        timeout: std::time::Duration::from_millis(500),
        ..Limits::default()
    };
    let url = serve_with("limit-flight-timeout", limits).await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let err = tokio::time::timeout(std::time::Duration::from_secs(10), run(&mut c, &slow_sql()))
        .await
        .expect("the deadline must end the call")
        .unwrap_err();
    assert_eq!(code(&err), Some(tonic::Code::DeadlineExceeded), "{err}");
    assert!(
        err.to_string().contains("query exceeded the 500ms limit"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_over_the_row_cap_is_refused() {
    let limits = Limits {
        max_rows: 1,
        ..Limits::default()
    };
    let url = serve_with("limit-rows", limits).await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let err = run(&mut c, "SELECT * FROM traces").await.unwrap_err();
    assert_eq!(code(&err), Some(tonic::Code::ResourceExhausted), "{err}");
    assert!(
        err.to_string()
            .contains("result exceeds 1 rows; add a LIMIT"),
        "{err}"
    );
    let one = run(&mut c, "SELECT * FROM traces LIMIT 1")
        .await
        .expect("N rows is OK");
    assert_eq!(count(&one), 1);
}

fn long_scan_sql() -> String {
    let from: Vec<_> = (0..30).map(|i| format!("traces t{i}")).collect();
    format!("SELECT t0.span_id FROM {}", from.join(", "))
}

fn is_busy(e: &FlightError) -> bool {
    code(e) == Some(tonic::Code::ResourceExhausted)
        && e.to_string()
            .contains("too many concurrent queries, retry shortly")
}

async fn until_admitted(c: &mut Client, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match run(c, "SELECT * FROM traces").await {
            Ok(b) => break assert_eq!(count(&b), 3),
            Err(e) if is_busy(&e) => {
                assert!(std::time::Instant::now() < deadline, "{what}");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_server_refuses_fast_and_recovers() {
    let limits = Limits {
        max_concurrent: 1,
        // The row cap must not end the held stream: only the drop may release it.
        max_rows: u64::MAX,
        ..Limits::default()
    };
    let url = serve_with("limit-busy", limits).await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let info = c
        .execute(long_scan_sql(), None)
        .await
        .expect("planning ends, permit back");
    let held = c
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .expect("do_get");
    let started = std::time::Instant::now();
    let err = c
        .execute("SELECT * FROM traces".into(), None)
        .await
        .unwrap_err();
    assert!(is_busy(&err), "{err}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(1),
        "refused, not queued"
    );
    drop(held);
    until_admitted(&mut c, "a dropped DoGet stream kept its permit").await;
}

/// DuckDB, except that the first query never returns.
struct StallFirst {
    engine: DuckDbEngine,
    armed: std::sync::atomic::AtomicBool,
    stalled: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl QueryEngine for StallFirst {
    async fn schema(&self, sql: &str) -> Result<arrow::datatypes::SchemaRef, ReadError> {
        self.engine.schema(sql).await
    }
    async fn query(&self, sql: &str) -> Result<spurdb::query_service::QueryResult, ReadError> {
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.stalled.notify_one();
            std::future::pending().await
        }
        self.engine.query(sql).await
    }
    async fn explain(&self, sql: &str) -> Result<String, ReadError> {
        self.engine.explain(sql).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_do_get_abandoned_before_its_first_batch_returns_its_permit() {
    let limits = Limits {
        max_concurrent: 1,
        ..Limits::default()
    };
    let stalled = Arc::new(tokio::sync::Notify::new());
    let engine = StallFirst {
        engine: iceberg_engine("limit-busy-await").await,
        armed: true.into(),
        stalled: Arc::clone(&stalled),
    };
    let url = serve_engine(engine, limits).await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let ticket = c
        .execute("SELECT * FROM traces".into(), None)
        .await
        .expect("plan")
        .endpoint[0]
        .ticket
        .clone()
        .unwrap();
    let mut slow = client(&url, "pk1", "sk1").await.expect("auth");
    let pending = tokio::spawn(async move { slow.do_get(ticket).await.map(drop) });
    tokio::time::timeout(std::time::Duration::from_secs(5), stalled.notified())
        .await
        .expect("the DoGet reached the engine");
    let err = c
        .execute("SELECT * FROM traces".into(), None)
        .await
        .unwrap_err();
    assert!(is_busy(&err), "the stalled DoGet holds the permit: {err}");
    pending.abort();
    until_admitted(&mut c, "a DoGet dropped mid-query kept its permit").await;
}

async fn explain_over_flight(url: &str) -> String {
    explain_sql(url, "EXPLAIN SELECT count(*) FROM traces").await
}

async fn explain_sql(url: &str, sql: &str) -> String {
    use arrow::array::AsArray;
    let mut c = client(url, "pk1", "sk1").await.expect("auth");
    let b = run(&mut c, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(count(&b), 1, "one plan row");
    let plan = b.iter().find(|b| b.num_rows() == 1).unwrap();
    assert_eq!(plan.schema().field(0).name(), "plan");
    plan.column(0).as_string::<i32>().value(0).to_string()
}

fn assert_no_leak(plan: &str, root: &std::path::Path) {
    let root = root.display().to_string();
    let lower = plan.to_lowercase();
    assert!(!plan.trim().is_empty(), "empty plan");
    for needle in [
        "duckdb",
        "://",
        "metadata.json",
        ".parquet",
        "iceberg_scan",
        "read_parquet",
        "parquet_scan",
    ] {
        assert!(!lower.contains(needle), "plan names {needle:?}:\n{plan}");
    }
    assert!(!plan.contains(&root), "plan names the location:\n{plan}");
    for f in parquet_files(std::path::Path::new(&root)) {
        let name = f.file_stem().unwrap().to_string_lossy().to_string();
        assert!(!plan.contains(&name), "plan names {name}:\n{plan}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_over_flight_names_no_path_or_engine_iceberg() {
    let url = serve("explain-iceberg").await;
    let plan = explain_over_flight(&url).await;
    println!("iceberg plan:\n{plan}");
    let warehouse = tempdir_path("explain-iceberg");
    assert_no_leak(&plan, &warehouse);
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_over_flight_names_no_path_or_engine_parquet() {
    let dir = parquet_dir("explain-pq", &["s1", "s2"]);
    let url = serve_engine(parquet_engine(&dir).await, Limits::default()).await;
    let plan = explain_over_flight(&url).await;
    println!("parquet plan:\n{plan}");
    assert_no_leak(&plan, &dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_of_a_bad_column_is_an_invalid_query_at_planning() {
    let url = serve("explain-bad").await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let err = run(&mut c, "EXPLAIN SELECT no_such_column FROM traces")
        .await
        .unwrap_err();
    assert_eq!(code(&err), Some(tonic::Code::InvalidArgument), "{err}");
    assert!(!err.to_string().to_lowercase().contains("duckdb"), "{err}");
}

fn uneven_ids() -> Vec<String> {
    (0..203).map(|i| format!("s{i}")).collect()
}

fn uneven(ids: &[String]) -> Vec<&str> {
    ids.iter().map(String::as_str).collect()
}

async fn serve_uneven_iceberg(tag: &str) -> String {
    let ids = uneven_ids();
    let (sink, catalog) = table(tag, &uneven(&ids)).await;
    std::mem::forget(sink);
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    serve_engine(engine, Limits::default()).await
}

async fn serve_uneven_parquet(tag: &str) -> String {
    let ids = uneven_ids();
    let dir = parquet_dir(tag, &uneven(&ids));
    serve_engine(parquet_engine(&dir).await, Limits::default()).await
}

const PLANNED: &[&str] = &[
    "EXPLAIN SELECT count(*) FROM traces",
    "EXPLAIN SELECT * FROM traces",
    "EXPLAIN SELECT s.span_id FROM traces s JOIN traces p ON s.parent_span_id = p.span_id",
];

fn assert_no_estimate(plan: &str) {
    let b = plan.as_bytes();
    let tilde_digit = b.windows(2).any(|w| w[0] == b'~' && w[1].is_ascii_digit());
    assert!(!tilde_digit, "plan carries an estimate:\n{plan}");
    assert!(
        !plan.to_lowercase().contains("estimated cardinality"),
        "{plan}"
    );
    for n in ["203", "200"] {
        assert!(!plan.contains(n), "plan names {n}:\n{plan}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_reveals_no_row_count_iceberg() {
    let url = serve_uneven_iceberg("explain-est-ice").await;
    for sql in PLANNED {
        assert_no_estimate(&explain_sql(&url, sql).await);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_reveals_no_row_count_parquet() {
    let url = serve_uneven_parquet("explain-est-pq").await;
    for sql in PLANNED {
        assert_no_estimate(&explain_sql(&url, sql).await);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_of_a_slash_literal_the_caller_wrote_succeeds() {
    for url in [
        serve_uneven_iceberg("explain-lit-ice").await,
        serve_uneven_parquet("explain-lit-pq").await,
    ] {
        let plan = explain_sql(
            &url,
            "EXPLAIN SELECT * FROM traces WHERE name = 'GET /api/x'",
        )
        .await;
        assert!(
            plan.contains("GET /api/x"),
            "the literal is echoed:\n{plan}"
        );
        let plan = explain_sql(
            &url,
            "EXPLAIN SELECT * FROM traces WHERE name LIKE '%/v1/%'",
        )
        .await;
        assert!(plan.contains("/v1/"), "the pattern is echoed:\n{plan}");
    }
}

fn with_others(others: usize, other_name: &'static str) -> Vec<(String, &'static str)> {
    let mine = (0..3).map(|i| (format!("s{i}"), "aaa"));
    let theirs = (0..others).map(move |i| (format!("z{i:03}"), other_name));
    mine.chain(theirs).collect()
}

fn borrowed<'a>(rows: &'a [(String, &'static str)]) -> Vec<(&'a str, &'a str)> {
    rows.iter().map(|(s, n)| (s.as_str(), *n)).collect()
}

async fn serve_iceberg_with_others(tag: &str, others: usize, name: &'static str) -> String {
    let rows = with_others(others, name);
    let (sink, catalog) = table_named(tag, &borrowed(&rows)).await;
    std::mem::forget(sink);
    let engine = DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine");
    serve_engine(engine, Limits::default()).await
}

async fn serve_parquet_with_others(tag: &str, others: usize, name: &'static str) -> String {
    let rows = with_others(others, name);
    let versions: Vec<_> = borrowed(&rows)
        .into_iter()
        .map(|(s, n)| (s, 1_000, n))
        .collect();
    let dir = tempdir(tag);
    flush_versions(&dir, &versions);
    serve_engine(parquet_engine(&dir).await, Limits::default()).await
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_does_not_fold_a_filter_on_table_statistics() {
    let url = serve_parquet_with_others("explain-fold", 1, "mmm").await;
    let q = |v: &str| format!("EXPLAIN SELECT * FROM traces WHERE name = '{v}'");
    let inside = explain_sql(&url, &q("mmm")).await;
    let outside = explain_sql(&url, &q("zzz")).await;
    assert!(
        !inside.contains("EMPTY_RESULT") && !outside.contains("EMPTY_RESULT"),
        "{outside}"
    );
    assert_eq!(inside.replace("mmm", "zzz"), outside);
}

const SHAPED: &str = "EXPLAIN SELECT s.span_id FROM traces s JOIN traces p ON s.span_id = p.parent_span_id WHERE s.name = 'mmm'";

#[tokio::test(flavor = "multi_thread")]
async fn explain_is_independent_of_other_rows_iceberg() {
    let few = serve_iceberg_with_others("explain-indep-ice-a", 3, "bbb").await;
    let many = serve_iceberg_with_others("explain-indep-ice-b", 200, "zzz").await;
    assert_eq!(
        explain_sql(&few, SHAPED).await,
        explain_sql(&many, SHAPED).await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_is_independent_of_other_rows_parquet() {
    let few = serve_parquet_with_others("explain-indep-p-a", 3, "bbb").await;
    let many = serve_parquet_with_others("explain-indep-p-b", 200, "zzz").await;
    assert_eq!(
        explain_sql(&few, SHAPED).await,
        explain_sql(&many, SHAPED).await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_of_a_long_slash_literal_succeeds() {
    let lit = "GET /api/v1/users/12345/orders";
    for url in [
        serve_uneven_iceberg("explain-long-ice").await,
        serve_uneven_parquet("explain-long-pq").await,
    ] {
        let plan = explain_sql(
            &url,
            &format!("EXPLAIN SELECT * FROM traces WHERE name = '{lit}'"),
        )
        .await;
        assert!(plan.contains(lit), "the literal is echoed whole:\n{plan}");
    }
}

/// Tonic stops polling once flow control stalls.
#[tokio::test(flavor = "multi_thread")]
async fn an_unread_do_get_releases_its_permit_at_the_deadline() {
    // Generous: loaded CI runners are slow to the first batch.
    let timeout = std::time::Duration::from_secs(10);
    let limits = Limits {
        timeout,
        max_concurrent: 1,
        max_rows: u64::MAX,
    };
    let url = serve_with("limit-unread", limits).await;
    let mut c = client(&url, "pk1", "sk1").await.expect("auth");
    let ticket = Ticket {
        ticket: TicketStatementQuery {
            statement_handle: long_scan_sql().into_bytes().into(),
        }
        .as_any()
        .encode_to_vec()
        .into(),
    };
    let mut tries = 0;
    let _unread = loop {
        match c.do_get(ticket.clone()).await {
            Ok(s) => break s,
            Err(e) if code(&e) == Some(tonic::Code::DeadlineExceeded) && tries < 20 => tries += 1,
            Err(e) => panic!("{e}"),
        }
    };
    let deadline = std::time::Instant::now() + timeout + std::time::Duration::from_secs(2);
    loop {
        match run(&mut c, "SELECT * FROM traces").await {
            Ok(b) => break assert_eq!(count(&b), 3),
            Err(e) if is_busy(&e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "an unread DoGet held its permit past the deadline"
                );
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_of_a_url_literal_the_caller_wrote_succeeds() {
    for url in [
        serve_uneven_iceberg("explain-url-ice").await,
        serve_uneven_parquet("explain-url-pq").await,
    ] {
        let sql = "EXPLAIN SELECT * FROM traces WHERE name = 'https://api.example.com/v1/x'";
        let plan = explain_sql(&url, sql).await;
        assert!(
            plan.contains("https://api.example.com/v1/x"),
            "the literal is echoed:\n{plan}"
        );
    }
}

type Derived = [Option<f64>; 4];
type DerivedCase = (&'static str, Option<&'static str>, Option<&'static str>);

const DERIVED_CASES: &[(DerivedCase, Derived)] = &[
    (
        ("a", Some(r#"{"input":10,"output":5,"total":15}"#), None),
        [Some(10.0), Some(5.0), Some(15.0), None],
    ),
    (
        (
            "b",
            Some(r#"{"prompt_tokens":7,"completion_tokens":3}"#),
            None,
        ),
        [Some(7.0), Some(3.0), Some(10.0), None],
    ),
    (
        ("c", Some(r#"{"input":2}"#), None),
        [Some(2.0), None, Some(2.0), None],
    ),
    (("d", None, None), [None, None, None, None]),
    (
        ("e", None, Some(r#"{"total":0.12}"#)),
        [None, None, None, Some(0.12)],
    ),
    (
        ("f", None, Some(r#"{"input":0.1,"output":0.02}"#)),
        [None, None, None, Some(0.12)],
    ),
    (
        ("g", Some(r#"{"input_tokens":4,"output_tokens":6}"#), None),
        [Some(4.0), Some(6.0), Some(10.0), None],
    ),
];

fn detail_span(id: &str, usage: Option<&str>, cost: Option<&str>) -> Span {
    use spurdb::writer::otlp::AnyValue;
    let mut sp = span(id);
    let mut attrs = HashMap::default();
    if let Some(u) = usage {
        attrs.insert(
            "trace.observation.usage_details".into(),
            AnyValue::Str(u.into()),
        );
    }
    if let Some(c) = cost {
        attrs.insert(
            "trace.observation.cost_details".into(),
            AnyValue::Str(c.into()),
        );
    }
    sp.attributes = attrs;
    sp
}

async fn derived_iceberg(tag: &str) -> DuckDbEngine {
    let warehouse = format!("file://{}", tempdir(tag).display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        std::time::Duration::ZERO,
    )
    .await
    .expect("sink");
    let mut recs = Vec::new();
    for (i, ((id, u, c), _)) in DERIVED_CASES.iter().enumerate() {
        let conv = convert(&detail_span(id, *u, *c), 1_000 + i as i64);
        recs.push(conv.record);
    }
    sink.append(&recs).expect("append");
    flush_and_publish(&mut sink).await.expect("flush");
    std::mem::forget(sink);
    DuckDbEngine::iceberg(catalog, ident())
        .await
        .expect("engine")
}

fn flush_details(dir: &std::path::Path, cases: &[DerivedCase]) {
    use spurdb::writer::arrow_batch::ColumnWriter;
    use support::TestParquetWriter;
    let mut w = ColumnWriter::new(spurdb::common::schema::SchemaVersion::V1);
    for (i, (id, u, c)) in cases.iter().enumerate() {
        let conv = convert(&detail_span(id, *u, *c), 1_000 + i as i64);
        for (k, v) in conv.record.columns.iter() {
            w.set(k, v);
        }
        w.end_row();
    }
    let tb = w.finish().expect("finish").expect("rows");
    let mut sink = TestParquetWriter::new(dir);
    sink.append_batches(&[tb]).expect("append");
    sink.flush().expect("flush");
}

async fn derived_of(engine: &dyn QueryEngine) -> Vec<(String, Derived)> {
    use arrow::array::{Array, AsArray, Float64Array};
    let batches: Vec<_> = engine
        .query(
            "SELECT span_id, usage_input, usage_output, usage_total, cost_total \
             FROM traces ORDER BY span_id",
        )
        .await
        .expect("query")
        .batches
        .try_collect()
        .await
        .expect("stream");
    let mut out = Vec::new();
    for b in &batches {
        let ids = b.column(0).as_string::<i32>();
        let nums: Vec<&Float64Array> = (1..5)
            .map(|i| b.column(i).as_primitive_opt().expect("DOUBLE"))
            .collect();
        for i in 0..b.num_rows() {
            let mut d = [None; 4];
            for (j, n) in nums.iter().enumerate() {
                d[j] = (!n.is_null(i)).then(|| n.value(i));
            }
            out.push((ids.value(i).to_string(), d));
        }
    }
    out
}

fn assert_derived(got: &[(String, Derived)], want: &[(&str, Derived)]) {
    assert_eq!(got.len(), want.len(), "{got:?}");
    for ((gid, g), (wid, w)) in got.iter().zip(want) {
        assert_eq!(gid, wid);
        for (col, (a, b)) in DERIVED.iter().zip(g.iter().zip(w)) {
            match (a, b) {
                (None, None) => {}
                (Some(a), Some(b)) => assert!((a - b).abs() < 1e-9, "{gid}.{col}: {a} != {b}"),
                _ => panic!("{gid}.{col}: got {a:?}, want {b:?}"),
            }
        }
    }
}

fn derived_want() -> Vec<(&'static str, Derived)> {
    DERIVED_CASES
        .iter()
        .map(|((id, _, _), d)| (*id, *d))
        .collect()
}

async fn assert_derived_engine(engine: &DuckDbEngine) {
    assert_derived(&derived_of(engine).await, &derived_want());
    let sum = pairs(engine, "SELECT 'x', sum(usage_total) FROM traces").await;
    assert_eq!(sum, vec![("x".to_string(), "37.0".to_string())]);
    let schema = engine
        .schema("SELECT * FROM traces WHERE false")
        .await
        .expect("schema");
    let tail: Vec<_> = schema.fields().iter().rev().take(4).rev().collect();
    assert_eq!(
        tail.iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        DERIVED
    );
    assert!(tail
        .iter()
        .all(|f| f.data_type() == &arrow::datatypes::DataType::Float64));
}

#[tokio::test(flavor = "multi_thread")]
async fn derived_columns_iceberg() {
    assert_derived_engine(&derived_iceberg("derived-ice").await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn derived_columns_parquet() {
    let dir = tempdir("derived-pq");
    let cases: Vec<_> = DERIVED_CASES.iter().map(|(c, _)| *c).collect();
    flush_details(&dir, &cases);
    assert_derived_engine(&parquet_engine(&dir).await).await;
}

/// Malformed JSON cannot come through `convert`, so the stored strings are rewritten.
#[tokio::test(flavor = "multi_thread")]
async fn derived_columns_are_null_for_malformed_json() {
    let dir = tempdir("derived-bad");
    let ids = ["m1", "m2", "m3", "m4", "m5", "m6"];
    let cases: Vec<DerivedCase> = ids.iter().map(|id| (*id, None, None)).collect();
    flush_details(&dir, &cases);
    let bad = [
        ("m1", "not json"),
        ("m2", "{}"),
        ("m3", "[1,2]"),
        ("m4", r#"{"input":"7","note":"x"}"#),
        ("m5", "{\"input\":"),
        ("m6", "5"),
    ];
    let arms: String = bad
        .iter()
        .map(|(id, v)| format!("WHEN '{id}' THEN '{}'", v.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(" ");
    let src = parquet_files(&dir).pop().expect("a file");
    let out = src.parent().unwrap().join("traces-rewritten.parquet");
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch(&format!(
        "COPY (SELECT * REPLACE (CASE span_id {arms} END AS provided_usage_details, \
         CASE span_id {arms} END AS provided_cost_details) FROM read_parquet('{}', hive_partitioning = false)) \
         TO '{}' (FORMAT parquet)",
        src.display(),
        out.display()
    ))
    .unwrap();
    std::fs::remove_file(&src).unwrap();
    let engine = parquet_engine(&dir).await;
    let want: Vec<_> = ids.iter().map(|id| (*id, [None; 4])).collect();
    assert_derived(&derived_of(&engine).await, &want);
}

#[tokio::test(flavor = "multi_thread")]
async fn derived_percentile_cont_runs() {
    let engine = derived_iceberg("derived-pct").await;
    let sql = "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY usage_total) FROM traces";
    let got = scoped(&engine, sql).await.expect("percentile_cont");
    let v = arrow::compute::cast(got[0].column(0), &arrow::datatypes::DataType::Float64).unwrap();
    assert_eq!(
        arrow::array::cast::AsArray::as_primitive::<arrow::datatypes::Float64Type>(&v).value(0),
        10.0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn derived_columns_do_not_break_explain_or_tenancy() {
    let dir = tempdir("derived-explain");
    flush_details(
        &dir,
        &[("a", Some(r#"{"input":1}"#), None), ("b", None, None)],
    );
    let url = serve_engine(parquet_engine(&dir).await, Limits::default()).await;
    let plan = explain_sql(
        &url,
        "EXPLAIN SELECT sum(usage_total), avg(cost_total) FROM traces",
    )
    .await;
    assert_no_leak(&plan, &dir);
    assert_no_estimate(&plan);
}

fn flush_usage_versions(dir: &std::path::Path, versions: &[(&str, i64, &str)]) {
    use spurdb::writer::arrow_batch::ColumnWriter;
    use support::TestParquetWriter;
    let mut w = ColumnWriter::new(spurdb::common::schema::SchemaVersion::V1);
    for (id, ts, usage) in versions {
        let c = convert(&detail_span(id, Some(usage), None), *ts);
        for (k, v) in c.record.columns.iter() {
            w.set(k, v);
        }
        w.end_row();
    }
    let tb = w.finish().expect("finish").expect("rows");
    let mut sink = TestParquetWriter::new(dir);
    sink.append_batches(&[tb]).expect("append");
    sink.flush().expect("flush");
}

#[tokio::test(flavor = "multi_thread")]
async fn derived_usage_preserves_stored_versions() {
    let dir = tempdir("derived-versions");
    // Neither first nor last wins for both keys.
    flush_usage_versions(
        &dir,
        &[
            ("s1", 2_000, r#"{"total":100}"#),
            ("s3", 1_000, r#"{"total":5}"#),
        ],
    );
    flush_usage_versions(
        &dir,
        &[
            ("s1", 1_000, r#"{"total":1}"#),
            ("s3", 3_000, r#"{"total":50}"#),
        ],
    );
    let on = parquet_engine(&dir).await;
    let got = pairs(
        &on,
        "SELECT span_id, usage_total FROM traces ORDER BY span_id, usage_total",
    )
    .await;
    assert_eq!(
        got,
        [
            ("s1".into(), "1.0".into()),
            ("s1".into(), "100.0".into()),
            ("s3".into(), "5.0".into()),
            ("s3".into(), "50.0".into())
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn pinned_snapshot_queries_and_schema_survive_catalog_loss() {
    let (_sink, catalog) = table("pinned-snapshot", &["s1"]).await;
    let engine = DuckDbEngine::iceberg(Arc::clone(&catalog), ident())
        .await
        .expect("engine");
    // Queries bind to the pinned metadata file, so a failed refresh keeps serving it.
    catalog.drop_table(&ident()).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    for _ in 0..3 {
        let schema = engine
            .schema("SELECT span_id, input, output FROM traces")
            .await
            .unwrap();
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(rows(&engine, "SELECT * FROM traces").await, 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_rejects_unsupported_schema_metadata_and_accepts_legacy_v1() {
    use parquet::file::{metadata::KeyValue, properties::WriterProperties};
    let dir = parquet_dir("schema-version", &["s1"]);
    let file = parquet_files(&dir).pop().unwrap();
    let batch = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(&file).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap();
    let legacy = spurdb::writer::parquet::encode(
        std::slice::from_ref(&batch),
        parquet::basic::Compression::UNCOMPRESSED,
    )
    .unwrap();
    std::fs::write(&file, legacy).unwrap();
    let engine = parquet_engine(&dir).await;
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 1);
    let properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new(
            spurdb::common::schema::VERSION_METADATA_KEY.into(),
            Some("V2".into()),
        )]))
        .build();
    let unsupported = spurdb::writer::parquet::encode_with(&[batch], properties).unwrap();
    std::fs::write(&file, unsupported).unwrap();
    let error = engine
        .query("SELECT * FROM traces")
        .await
        .err()
        .expect("unsupported version is rejected");
    assert!(
        error
            .to_string()
            .contains("unsupported trace schema version"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_existing_naive_timestamp_table_is_still_readable() {
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::TableCreation;

    let dir = tempdir("iceberg-old-timestamps");
    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .unwrap();
    ensure_namespace(catalog.as_ref(), NS).await.unwrap();
    let current = spurdb::writer::iceberg::table::iceberg_schema_pub().unwrap();
    let mut fields = current.as_struct().fields().to_vec();
    for (i, (name, _)) in spurdb::common::schema::v1().iter().enumerate() {
        if spurdb::common::schema::is_time_column(name) {
            fields[i] = Arc::new(NestedField::optional(
                i as i32 + 1,
                *name,
                Type::Primitive(PrimitiveType::Timestamp),
            ));
        }
    }
    let old = Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .unwrap();
    catalog
        .create_table(
            &NamespaceIdent::new(NS.into()),
            TableCreation::builder()
                .name(TABLE.into())
                .partition_spec(spurdb::writer::iceberg::table::partition_spec(&old).unwrap())
                .schema(old)
                .properties(HashMap::from([
                    ("spurdb.table-version".to_string(), "2".to_string()),
                    (
                        spurdb::common::schema::VERSION_METADATA_KEY.to_string(),
                        "V1".to_string(),
                    ),
                ]))
                .build(),
        )
        .await
        .unwrap();
    let engine = DuckDbEngine::iceberg(Arc::clone(&catalog), ident())
        .await
        .expect("reading an older table stays supported");
    assert_eq!(rows(&engine, "SELECT * FROM traces").await, 0);
    assert_eq!(
        rows(
            &engine,
            "SELECT * FROM traces WHERE start_time > now() - INTERVAL '1 day'"
        )
        .await,
        0
    );
    let err = TestIcebergWriter::new(
        catalog,
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        std::time::Duration::ZERO,
    )
    .await
    .err()
    .expect("an older table must be refused for writing");
    assert!(
        err.to_string().contains("spurdb.table-version=2")
            && err.to_string().contains("this build needs 3"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn iceberg_writer_and_query_agree_on_schema_versions() {
    for version in [None, Some("V1"), Some("V2")] {
        let dir = tempdir(&format!("iceberg-schema-{}", version.unwrap_or("legacy")));
        let catalog = memory_catalog(&format!("file://{}", dir.display()))
            .await
            .unwrap();
        ensure_namespace(catalog.as_ref(), NS).await.unwrap();
        let schema = spurdb::writer::iceberg::table::iceberg_schema_pub().unwrap();
        let mut properties = HashMap::from([("spurdb.table-version".to_string(), "3".to_string())]);
        if let Some(version) = version {
            properties.insert(
                spurdb::common::schema::VERSION_METADATA_KEY.into(),
                version.into(),
            );
        }
        catalog
            .create_table(
                &NamespaceIdent::new(NS.into()),
                iceberg::TableCreation::builder()
                    .name(TABLE.into())
                    .partition_spec(
                        spurdb::writer::iceberg::table::partition_spec(&schema).unwrap(),
                    )
                    .schema(schema)
                    .properties(properties)
                    .build(),
            )
            .await
            .unwrap();
        let writer = TestIcebergWriter::new(
            Arc::clone(&catalog),
            NS,
            TABLE,
            spurdb::common::schema::SchemaVersion::V1,
            std::time::Duration::ZERO,
        )
        .await;
        let reader = DuckDbEngine::new(Source::Iceberg {
            catalog,
            table: ident(),
        })
        .await;
        if version == Some("V2") {
            assert!(writer
                .err()
                .unwrap()
                .to_string()
                .contains("unsupported trace schema version"));
            assert!(reader
                .err()
                .unwrap()
                .to_string()
                .contains("unsupported trace schema version"));
        } else {
            assert!(writer.is_ok());
            assert_eq!(rows(&reader.unwrap(), "SELECT * FROM traces").await, 0);
        }
    }
}
