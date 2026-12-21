// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::catalog::{ensure_namespace, memory_catalog};
use crate::common::config::{CatalogKind, IcebergConfig};
use crate::query_service::duckdb_engine::snapshot::*;
use crate::writer::iceberg::IcebergWriter;
use crate::writer::otlp::Span;
use crate::writer::workers::SpanWrite;
use crate::writer::workers::{WorkerConfig, Workers};
use iceberg::NamespaceIdent;
use iceberg::TableIdent;
use std::sync::{Arc, Mutex};
use std::time::Duration;

async fn append(workers: &Workers, writer: &IcebergWriter, id: &str, start_nanos: u64) {
    let before = writer
        .catalog()
        .load_table(writer.ident())
        .await
        .unwrap()
        .metadata()
        .current_snapshot_id();
    workers
        .write_spans(
            vec![Span {
                trace_id: "trace".into(),
                span_id: id.into(),
                start_time_unix_nano: start_nanos,
                resource_attributes: Arc::new(Default::default()),
                ..Default::default()
            }],
            SpanWrite {
                written_at_micros: 1000,
                event_bytes: 0,
                body_bytes: 1,
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let table = writer.catalog().load_table(writer.ident()).await.unwrap();
            if table.metadata().current_snapshot_id() != before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshots_prune_partitions_pin_old_queries_and_survive_refresh_failure() {
    let root = std::env::temp_dir().join(format!(
        "spurdb-snapshot-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&root).unwrap();
    let warehouse = format!("file://{}", root.display());
    let catalog = memory_catalog(&warehouse).await.unwrap();
    ensure_namespace(catalog.as_ref(), "test").await.unwrap();
    let table = TableIdent::new(NamespaceIdent::new("test".into()), "traces".into());
    let cfg = IcebergConfig {
        namespace: "test".into(),
        table: "traces".into(),
        schema_version: crate::common::schema::SchemaVersion::V1,
        catalog: CatalogKind::Memory,
        catalog_uri: None,
        warehouse,
        commit_interval: Duration::ZERO,
        expire_interval: None,
        expire_older_than: Duration::from_secs(86400),
        recovery_interval: None,
        recovery_min_age: Duration::ZERO,
        catalog_timeout: Duration::from_secs(2),
        commit_timeout: Duration::from_secs(2),
        s3_path_style_access: false,
    };
    let writer = Arc::new(
        IcebergWriter::with_catalog(&cfg, catalog.clone())
            .await
            .unwrap(),
    );
    let workers = Workers::with_table_writer(
        writer.clone(),
        WorkerConfig {
            threads: 1,
            max_bytes: 1,
            ..WorkerConfig::default()
        },
    )
    .unwrap();
    append(&workers, &writer, "one", 0).await;
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "INSTALL iceberg; LOAD iceberg; INSTALL json; LOAD json; SET GLOBAL TimeZone = 'UTC';",
    )
    .unwrap();
    let db = Arc::new(Mutex::new(conn));
    let snapshots = Snapshots::new(Arc::clone(&catalog), table.clone(), Arc::clone(&db));
    let old = snapshots.reload().await.unwrap();
    assert!(
        Arc::ptr_eq(&old, &snapshots.reload().await.unwrap()),
        "unchanged metadata must reuse the pinned snapshot"
    );
    append(&workers, &writer, "two", 86_400_000_000_000).await;
    let new = snapshots.reload().await.unwrap();
    assert_ne!(old.metadata, new.metadata);
    let count = |body: &str| -> i64 {
        db.lock()
            .unwrap()
            .query_row(&format!("SELECT count(*) FROM ({body})"), [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(
        count(&old.body),
        1,
        "a query pinned before refresh keeps its files"
    );
    assert_eq!(count(&new.body), 2);
    let location = catalog
        .load_table(&table)
        .await
        .unwrap()
        .metadata()
        .location()
        .to_string();
    let off_day = std::path::Path::new(location.strip_prefix("file://").unwrap())
        .join("data/start_time_day=1970-01-02");
    let file = std::fs::read_dir(off_day)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "parquet"))
        .unwrap();
    let hidden = root.join("hidden.parquet");
    std::fs::rename(&file, &hidden).unwrap();
    // A fresh connection cannot mask an unpruned file open with cached footers.
    let pruning = duckdb::Connection::open_in_memory().unwrap();
    pruning
        .execute_batch("LOAD iceberg; LOAD json; SET TimeZone = 'UTC';")
        .unwrap();
    let pruned = pruning.query_row(
        &format!("SELECT count(*) FROM ({}) WHERE start_time >= TIMESTAMP '1970-01-01 00:00:00' AND start_time < TIMESTAMP '1970-01-02 00:00:00'", new.body),
        [], |row| row.get::<_, i64>(0),
    );
    std::fs::rename(hidden, file).unwrap();
    assert_eq!(
        pruned.unwrap(),
        1,
        "an excluded partition must not be opened"
    );
    drop(pruning);
    catalog.drop_table(&table).await.unwrap();
    assert!(snapshots.reload().await.is_err());
    assert!(
        Arc::ptr_eq(&new, &snapshots.current().unwrap()),
        "failed refresh must not replace the last good snapshot"
    );
    assert_eq!(count(&snapshots.current().unwrap().body), 2);
    drop(snapshots);
    drop(db);
    workers.drain().await.unwrap();
    drop(workers);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}
