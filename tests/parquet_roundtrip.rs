// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! TestParquetWriter writes complete span records and the values survive a read-back.

mod support;

use arrow::array::{Array, ListArray, StringArray, TimestampMicrosecondArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use spurdb::writer::convert::convert;
use spurdb::writer::otlp::{AnyValue, Span};
use std::path::Path;
use support::TestParquetWriter;

fn span(trace: &str, span_id: &str, name: &str) -> Span {
    let attrs: Vec<(&str, AnyValue)> = vec![
        ("trace.observation.type", AnyValue::Str("generation".into())),
        ("gen_ai.request.model", AnyValue::Str("gpt-4o".into())),
        ("gen_ai.usage.input_tokens", AnyValue::Str("12".into())),
        ("gen_ai.usage.output_tokens", AnyValue::Str("9".into())),
        ("user.id", AnyValue::Str("user-42".into())),
        (
            "trace.observation.input",
            AnyValue::Str("what is spurdb?".into()),
        ),
        (
            "trace.observation.metadata.region",
            AnyValue::Str("us-west".into()),
        ),
        (
            "trace.tags",
            AnyValue::Array(vec![
                AnyValue::Str("prod".into()),
                AnyValue::Str("eval".into()),
            ]),
        ),
    ];
    Span {
        trace_id: trace.into(),
        span_id: span_id.into(),
        parent_span_id: String::new(),
        name: name.into(),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        end_time_unix_nano: 1_770_757_803_796_000_000,
        attributes: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        resource_attributes: std::sync::Arc::new(Default::default()),
        scope_name: Some("test-sdk".into()),
        scope_version: Some("1.0".into()),
        ..Default::default()
    }
}

fn table_file(dir: &Path, stem: &str) -> std::path::PathBuf {
    assert!(dir.exists(), "output dir exists");
    let mut found: Vec<_> = parquet_files(dir)
        .into_iter()
        .filter(|p| {
            p.file_name()
                .and_then(|f| f.to_str())
                .is_some_and(|f| f.starts_with(&format!("{stem}-")) && f.ends_with(".parquet"))
        })
        .collect();
    found.sort();
    assert_eq!(found.len(), 1, "expected one {stem} file, got {found:?}");
    found.pop().unwrap()
}

fn parquet_files(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p)
            } else if p.extension().is_some_and(|x| x == "parquet") {
                out.push(p)
            }
        }
    }
    out.sort();
    out
}

fn day_dirs(dir: &Path) -> Vec<String> {
    let mut rel: Vec<String> = parquet_files(dir)
        .iter()
        .map(|p| {
            p.strip_prefix(dir)
                .unwrap()
                .parent()
                .unwrap()
                .display()
                .to_string()
        })
        .collect();
    rel.dedup();
    rel
}

const MIDNIGHT_NS: u64 = 1_770_768_000_000_000_000; // 2026-02-11T00:00:00Z
const DAY_NS: u64 = 86_400_000_000_000;

fn span_at(trace: &str, span_id: &str, start_ns: u64) -> Span {
    let mut s = span(trace, span_id, "call");
    s.start_time_unix_nano = start_ns;
    s.end_time_unix_nano = start_ns + 1_000_000;
    s
}

fn flush_spans(dir: &Path, spans: &[Span]) {
    let mut sink = TestParquetWriter::new(dir);
    let mut records = Vec::new();
    for (i, sp) in spans.iter().enumerate() {
        let c = convert(sp, i as i64);
        records.push(c.record);
    }
    sink.append_batches(&spurdb::writer::arrow_batch::build(&records).unwrap())
        .unwrap();
    sink.flush().unwrap();
}

#[test]
fn a_flush_across_midnight_writes_one_object_per_day() {
    let dir = tempdir("midnight");
    flush_spans(
        &dir,
        &[
            span_at("t", "s1", MIDNIGHT_NS - 1_000),
            span_at("t", "s2", MIDNIGHT_NS + 1_000),
        ],
    );
    let files = parquet_files(&dir);
    assert_eq!(
        day_dirs(&dir),
        ["traces/date=2026-02-10", "traces/date=2026-02-11"]
    );
    assert_eq!(files.iter().map(|p| read(p).num_rows()).sum::<usize>(), 2);
}

#[test]
fn a_backfill_flush_over_three_days_loses_no_row() {
    let dir = tempdir("backfill");
    let days = [
        MIDNIGHT_NS - DAY_NS - 5_000,
        MIDNIGHT_NS - 1_000,
        MIDNIGHT_NS + 1_000,
        MIDNIGHT_NS + 2_000,
        MIDNIGHT_NS - 2 * DAY_NS + 7_000,
    ];
    let spans: Vec<Span> = days
        .iter()
        .enumerate()
        .map(|(i, ns)| span_at("t", &format!("s{i}"), *ns))
        .collect();
    flush_spans(&dir, &spans);
    assert_eq!(
        day_dirs(&dir),
        [
            "traces/date=2026-02-09",
            "traces/date=2026-02-10",
            "traces/date=2026-02-11"
        ]
    );
    let rows: usize = parquet_files(&dir).iter().map(|p| read(p).num_rows()).sum();
    assert_eq!(rows, 5);
}

#[test]
fn nothing_lands_flat_under_the_prefix() {
    let dir = tempdir("flat");
    flush_spans(&dir, &[span_at("t", "s1", MIDNIGHT_NS + 1_000)]);
    assert!(!parquet_files(&dir).is_empty());
    assert!(std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .all(|e| e.path().is_dir()));
}

fn has_table_file(dir: &Path, stem: &str) -> bool {
    parquet_files(dir).iter().any(|p| {
        p.file_name()
            .and_then(|f| f.to_str())
            .is_some_and(|f| f.starts_with(&format!("{stem}-")))
    })
}

fn read(path: &Path) -> arrow::record_batch::RecordBatch {
    let file = std::fs::File::open(path).unwrap_or_else(|e| panic!("open {path:?}: {e}"));
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    reader.next().expect("at least one batch").unwrap()
}

fn col<'a, T: 'static>(b: &'a arrow::record_batch::RecordBatch, name: &str) -> &'a T {
    b.column_by_name(name)
        .unwrap_or_else(|| panic!("no column {name}; have {:?}", b.schema().fields()))
        .as_any()
        .downcast_ref::<T>()
        .unwrap_or_else(|| panic!("column {name} has unexpected type"))
}

#[test]
fn all_span_columns_round_trip_in_one_table() {
    let dir = tempdir("roundtrip");
    let mut sink = TestParquetWriter::new(&dir);

    let a = convert(&span("trace-a", "span-1", "llm-call"), 1_000);
    let b = convert(&span("trace-a", "span-2", "tool-call"), 2_000);
    sink.append_batches(&spurdb::writer::arrow_batch::build(&[a.record, b.record]).unwrap())
        .unwrap();

    assert_eq!(sink.buffered(), 2);
    let written = sink.flush().unwrap();
    assert_eq!(written, 2, "two spans produce two complete rows");
    assert_eq!(sink.buffered(), 0, "flush drains the buffer");

    let n = read(&table_file(&dir, "traces"));
    assert_eq!(n.num_rows(), 2);

    let spans = col::<StringArray>(&n, "span_id");
    assert_eq!(spans.value(0), "span-1");
    assert_eq!(spans.value(1), "span-2");
    assert_eq!(col::<StringArray>(&n, "type").value(0), "GENERATION");
    assert_eq!(col::<StringArray>(&n, "name").value(1), "tool-call");
    assert_eq!(col::<StringArray>(&n, "user_id").value(0), "user-42");

    let start = col::<TimestampMicrosecondArray>(&n, "start_time");
    assert_eq!(start.value(0), 1_770_757_802_596_000);
    assert_eq!(
        col::<TimestampMicrosecondArray>(&n, "written_at").value(1),
        2_000
    );

    assert_eq!(
        col::<StringArray>(&n, "provided_usage_details").value(0),
        r#"{"input":12,"output":9}"#
    );

    let tags = col::<ListArray>(&n, "tags");
    let first = tags.value(0);
    let first = first.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(first.value(0), "prod");
    assert_eq!(first.value(1), "eval");

    let p = read(&table_file(&dir, "traces"));
    assert_eq!(p.num_rows(), 2);
    assert_eq!(col::<StringArray>(&p, "input").value(0), "what is spurdb?");
    let metadata = col::<arrow::array::MapArray>(&p, "metadata").value(0);
    let keys = metadata
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let values = metadata
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(keys.value(0), "region");
    assert_eq!(values.value(0), "us-west");

    assert!(n.column_by_name("input").is_some());
    assert!(p.column_by_name("provided_model_name").is_some());
}

#[test]
fn successive_flushes_do_not_collide() {
    let dir = tempdir("seq");
    let mut sink = TestParquetWriter::new(&dir);

    for i in 0..3 {
        let c = convert(&span("t", &format!("s{i}"), "call"), i as i64);
        sink.append_batches(&spurdb::writer::arrow_batch::build(&[c.record]).unwrap())
            .unwrap();
        assert_eq!(sink.flush().unwrap(), 1);
    }

    let mut trace_rows: Vec<_> = parquet_files(&dir)
        .into_iter()
        .filter(|p| {
            p.file_name()
                .and_then(|f| f.to_str())
                .is_some_and(|f| f.starts_with("traces-"))
        })
        .collect();
    trace_rows.sort();
    assert_eq!(
        trace_rows.len(),
        3,
        "one traces file per flush: {trace_rows:?}"
    );
    for path in &trace_rows {
        assert_eq!(read(path).num_rows(), 1);
    }
}

#[test]
fn empty_flush_writes_nothing() {
    let dir = tempdir("empty");
    let mut sink = TestParquetWriter::new(&dir);
    assert_eq!(sink.flush().unwrap(), 0);
    assert!(!dir.exists(), "no directory created for an empty flush");
}

/// Column order must not depend on HashMap iteration, or replay stops being idempotent.
#[test]
fn schema_order_is_deterministic() {
    let mut schemas = Vec::new();
    for run in 0..3 {
        let dir = tempdir(&format!("det{run}"));
        let mut sink = TestParquetWriter::new(&dir);
        let c = convert(&span("t", "s1", "call"), 7);
        sink.append_batches(&spurdb::writer::arrow_batch::build(&[c.record]).unwrap())
            .unwrap();
        sink.flush().unwrap();
        let b = read(&table_file(&dir, "traces"));
        schemas.push(
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(schemas[0], schemas[1]);
    assert_eq!(schemas[1], schemas[2]);
    assert_eq!(schemas[0][0], "trace_id");
    assert_eq!(schemas[0][1], "span_id");
}

#[test]
fn ragged_columns_become_nulls() {
    let dir = tempdir("ragged");
    let mut sink = TestParquetWriter::new(&dir);

    let full = convert(&span("t", "s1", "call"), 1);
    let mut bare_span = span("t", "s2", "call");
    bare_span.attributes.remove("user.id");
    let bare = convert(&bare_span, 2);

    sink.append_batches(&spurdb::writer::arrow_batch::build(&[full.record, bare.record]).unwrap())
        .unwrap();
    sink.flush().unwrap();

    let n = read(&table_file(&dir, "traces"));
    let users = col::<StringArray>(&n, "user_id");
    assert!(!users.is_null(0));
    assert_eq!(users.value(0), "user-42");
    assert!(
        users.is_null(1),
        "missing attribute should be null, not empty"
    );
}

#[test]
fn a_span_without_payload_columns_is_still_written() {
    let dir = tempdir("nopayload");
    let mut sink = TestParquetWriter::new(&dir);

    let mut s = span("t", "s1", "call");
    s.attributes.remove("trace.observation.input");
    s.attributes.remove("trace.observation.metadata.region");
    s.attributes.remove("trace.tags");
    let c = convert(&s, 1);
    assert!(!c.record.columns.contains_key("input"));

    sink.append_batches(&spurdb::writer::arrow_batch::build(&[c.record]).unwrap())
        .unwrap();
    assert_eq!(sink.flush().unwrap(), 1, "one complete span row is written");

    assert!(has_table_file(&dir, "traces"));
    let n = read(&table_file(&dir, "traces"));
    assert_eq!(n.num_rows(), 1, "the span is still recorded");
}

#[test]
fn extreme_timestamps_survive() {
    let dir = tempdir("extreme");
    let mut sink = TestParquetWriter::new(&dir);
    let mut s = span("t", "s1", "call");
    s.start_time_unix_nano = u64::MAX / 2;
    let c = convert(&s, i64::MAX);
    sink.append_batches(&spurdb::writer::arrow_batch::build(&[c.record]).unwrap())
        .unwrap();
    sink.flush().unwrap();

    let n = read(&table_file(&dir, "traces"));
    assert_eq!(
        col::<TimestampMicrosecondArray>(&n, "written_at").value(0),
        i64::MAX
    );
    assert_eq!(
        col::<TimestampMicrosecondArray>(&n, "start_time").value(0),
        (u64::MAX / 2 / 1_000) as i64
    );
}

#[test]
fn uncompressed_mode_is_readable() {
    let dir = tempdir("uncompressed");
    let mut sink = TestParquetWriter::new(&dir).uncompressed();
    let c = convert(&span("t", "s1", "call"), 1);
    sink.append_batches(&spurdb::writer::arrow_batch::build(&[c.record]).unwrap())
        .unwrap();
    sink.flush().unwrap();
    let n = read(&table_file(&dir, "traces"));
    assert_eq!(n.num_rows(), 1);
    assert_eq!(col::<StringArray>(&n, "span_id").value(0), "s1");
}

fn tempdir(tag: &str) -> std::path::PathBuf {
    // Per-pid: CARGO_TARGET_DIR is shared across worktrees.
    let d = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("parquet-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

#[test]
fn a_failed_flush_does_not_wedge_the_sink() {
    let dir = tempdir("wedge");
    let mut sink = TestParquetWriter::new(&dir);

    std::fs::create_dir_all(&dir).unwrap();
    let blocked = dir.join("blocked");
    std::fs::write(&blocked, b"x").unwrap();
    let mut bad = TestParquetWriter::new(&blocked);
    let c = convert(&span("t1", "s1", "x"), 1);
    bad.append(std::slice::from_ref(&c.record)).unwrap();
    assert!(bad.flush().is_err(), "writing into a file must fail");
    assert_eq!(
        bad.buffered(),
        0,
        "a failed flush must not retain its batch"
    );

    sink.append(&[c.record]).unwrap();
    sink.flush().expect("first flush");
    let other = convert(&span("t1", "s2", "x"), 2);
    sink.append(&[other.record]).unwrap();
    sink.flush()
        .expect("a later flush with a different schema still works");
}

#[test]
fn a_file_is_invisible_under_its_final_name_until_complete() {
    use spurdb::writer::arrow_batch::TableBatch;
    use spurdb::writer::sink::Table;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    let dir = tempdir("atomic");
    std::fs::create_dir_all(&dir).unwrap();
    let big = "x".repeat(64 * 1024);
    let col: StringArray = (0..512).map(|_| Some(big.as_str())).collect();
    let start: TimestampMicrosecondArray = (0..512).map(|_| Some(1_000)).collect();
    let schema = spurdb::common::schema::arrow_schema(spurdb::common::schema::SchemaVersion::V1);
    let mut columns = schema
        .fields()
        .iter()
        .map(|field| arrow::array::new_null_array(field.data_type(), 512))
        .collect::<Vec<_>>();
    columns[spurdb::common::schema::col::INPUT] = Arc::new(col);
    columns[spurdb::common::schema::col::START_TIME] = Arc::new(start);
    let batch = arrow::record_batch::RecordBatch::try_new(schema, columns).unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let watcher = {
        let (dir, done) = (dir.clone(), Arc::clone(&done));
        std::thread::spawn(move || {
            let (mut torn, mut saw_final_files) = (Vec::new(), 0usize);
            while !done.load(Ordering::SeqCst) {
                for path in parquet_files(&dir) {
                    let name = path.file_name().unwrap().to_string_lossy().to_string();
                    if name.starts_with("traces-") {
                        saw_final_files += 1;
                        let bytes = std::fs::read(&path).unwrap_or_default();
                        if !bytes.ends_with(b"PAR1") {
                            torn.push((name, bytes.len()));
                        }
                    }
                }
            }
            (torn, saw_final_files)
        })
    };
    let mut sink = TestParquetWriter::new(&dir).uncompressed();
    for _ in 0..8 {
        sink.append_batches(&[TableBatch {
            table: Table::Traces,
            batch: batch.clone(),
        }])
        .unwrap();
        sink.flush().unwrap();
    }
    done.store(true, Ordering::SeqCst);
    let (torn, saw_final_files) = watcher.join().unwrap();
    assert!(
        saw_final_files > 0,
        "the watcher never observed a file, so proved nothing"
    );
    assert!(torn.is_empty(), "saw partial files: {torn:?}");
}

#[test]
fn one_unwritable_day_does_not_stop_the_other_days() {
    let dir = tempdir("bad-day");
    std::fs::create_dir_all(dir.join("traces")).unwrap();
    std::fs::write(dir.join("traces/date=2026-02-10"), b"not a dir").unwrap();
    let mut sink = TestParquetWriter::new(&dir);
    let c = [
        convert(&span_at("t", "s1", MIDNIGHT_NS - 1_000), 1),
        convert(&span_at("t", "s2", MIDNIGHT_NS + 1_000), 2),
    ];
    let records: Vec<_> = c.into_iter().flat_map(|c| [c.record]).collect();
    sink.append_batches(&spurdb::writer::arrow_batch::build(&records).unwrap())
        .unwrap();
    assert!(sink.flush().is_err());
    assert_eq!(day_dirs(&dir), ["traces/date=2026-02-11"]);
}
