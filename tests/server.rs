// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

use std::path::PathBuf;
use std::time::Duration;

use arrow::array::Int64Array;
use spurdb::dashboard::ReadClient;
use tokio::process::{Child, Command};

struct Server {
    child: Child,
    log: PathBuf,
}

impl Server {
    async fn stop(mut self) {
        // Exercise the production signal path rather than killing the process.
        unsafe {
            libc::kill(self.child.id().unwrap() as i32, libc::SIGTERM);
        }
        let status = tokio::time::timeout(Duration::from_secs(30), self.child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(
            status.success(),
            "{}",
            std::fs::read_to_string(self.log).unwrap()
        );
    }
}

struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn addresses() -> Vec<String> {
    let listeners: Vec<_> = (0..6)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect()
}

fn start(dir: &Directory, name: &str, args: &[&str], addr: &[String]) -> Server {
    let log = dir.0.join(format!("{name}.log"));
    let file = std::fs::File::create(&log).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spurdb"));
    // Parquet and Iceberg tables cannot share a table directory.
    let storage = dir
        .0
        .join(if name == "iceberg" { "iceberg" } else { "data" });
    cmd.arg("start-server")
        .arg("--storage-path")
        .arg(&storage)
        .args(args)
        .current_dir(&dir.0)
        .kill_on_drop(true)
        .env("SPURDB_TABLE_FORMAT", "parquet")
        .env("SPURDB_WRITER_HOST", &addr[0])
        .env("SPURDB_GRPC_ADDR", &addr[5])
        .env("SPURDB_QUERY_HOST", &addr[1])
        .env("SPURDB_QUERY_METRICS_HOST", &addr[2])
        .env("SPURDB_DASHBOARD_HOST", &addr[3])
        .env("SPURDB_DASHBOARD_METRICS_ADDR", &addr[4])
        .env("SPURDB_QUERY_CACHE_DIR", dir.0.join("cache"))
        // A stale remote UI setting must not redirect the coupled dashboard.
        .env("SPURDB_DASHBOARD_QUERY_URL", "http://127.0.0.1:1")
        .stdout(file.try_clone().unwrap())
        .stderr(file);
    if args == ["--services", "writer"] {
        cmd.env("SPURDB_QUERY_HOST", "invalid");
    }
    if name == "iceberg" {
        cmd.env_remove("SPURDB_TABLE_FORMAT")
            .env("SPURDB_ICEBERG_COMMIT_INTERVAL_MS", "0")
            .env("SPURDB_QUERY_CATALOG_PRE_FETCH_MS", "0");
    }
    if args == ["--services", "query_service"] {
        cmd.env("SPURDB_WRITER_HOST", "invalid");
    }
    Server {
        child: cmd.spawn().unwrap(),
        log,
    }
}

async fn healthy(server: &mut Server, addr: &str) {
    for _ in 0..300 {
        if let Some(status) = server.child.try_wait().unwrap() {
            panic!(
                "server exited {status}: {}",
                std::fs::read_to_string(&server.log).unwrap()
            );
        }
        if reqwest::get(format!("http://{addr}/health"))
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "server not ready: {}",
        std::fs::read_to_string(&server.log).unwrap()
    );
}

async fn write(addr: &str) {
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/traces"))
        .header("content-type", "application/json")
        .body(include_str!("../scripts/local-e2e/traces.json"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
}

async fn query_and_dashboard(addr: &[String]) {
    let read = ReadClient::connect(&format!("http://{}", addr[1]))
        .await
        .unwrap();
    let rows = read.query("SELECT count(*) FROM traces").await.unwrap();
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        3
    );
    // No sign-in: the dashboard API answers a plain request.
    let response = reqwest::Client::new()
        .get(format!(
            "http://{}/api/traces?from=2026-02-10T00:00:00Z&to=2026-02-12T00:00:00Z",
            addr[3]
        ))
        .send()
        .await
        .unwrap();
    assert!(
        response.status().is_success(),
        "{}",
        response.text().await.unwrap()
    );
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["rows"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn all_in_one_and_split_services_serve_and_drain() {
    let dir = Directory(std::env::temp_dir().join(format!(
            "spurdb-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )));
    std::fs::create_dir_all(&dir.0).unwrap();
    let addr = addresses();
    let mut all = start(&dir, "all", &[], &addr);
    healthy(&mut all, &addr[0]).await;
    healthy(&mut all, &addr[2]).await;
    healthy(&mut all, &addr[4]).await;
    // The OTLP/gRPC listener is bound before HTTP starts serving.
    tokio::net::TcpStream::connect(&addr[5]).await.unwrap();
    write(&addr[0]).await;
    query_and_dashboard(&addr).await;
    let metrics = reqwest::get(format!("http://{}/metrics", addr[0]))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("spurdb_read_"),
        "read metrics missing from shared recorder"
    );
    all.stop().await;
    // Parquet: <storage path>/<database>/traces/<table>/date=<day>/.
    let table = dir.0.join("data/default_db/traces/traces_table");
    assert!(
        std::fs::read_dir(&table)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with("date=")),
        "no date= partition under {}",
        table.display()
    );

    let mut writer = start(&dir, "writer", &["--services", "writer"], &addr);
    healthy(&mut writer, &addr[0]).await;
    assert!(tokio::net::TcpStream::connect(&addr[1]).await.is_err());
    assert!(tokio::net::TcpStream::connect(&addr[3]).await.is_err());
    // A read-only instance ignores invalid writer configuration.
    let mut reader = start(&dir, "reader", &["--services", "query_service"], &addr);
    healthy(&mut reader, &addr[2]).await;
    healthy(&mut reader, &addr[4]).await;
    query_and_dashboard(&addr).await;
    reader.stop().await;
    writer.stop().await;

    let mut iceberg = start(&dir, "iceberg", &[], &addr);
    healthy(&mut iceberg, &addr[0]).await;
    healthy(&mut iceberg, &addr[2]).await;
    // A default Iceberg warehouse must start before the first trace exists.
    write(&addr[0]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    query_and_dashboard(&addr).await;
    iceberg.stop().await;
    // Iceberg: the same table path holds the data and metadata folders.
    let table = dir.0.join("iceberg/default_db/traces/traces_table");
    for folder in ["data", "metadata"] {
        assert!(
            table.join(folder).is_dir(),
            "{folder} missing under {}",
            table.display()
        );
    }
    assert!(dir.0.join("iceberg/catalog.db").is_file());

    let occupied = std::net::TcpListener::bind(&addr[3]).unwrap();
    let mut failed = start(&dir, "occupied-ui", &[], &addr);
    let status = tokio::time::timeout(Duration::from_secs(10), failed.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!status.success());
    assert!(std::fs::read_to_string(&failed.log)
        .unwrap()
        .contains("Address already in use"));
    assert!(tokio::net::TcpStream::connect(&addr[0]).await.is_err());
    drop(occupied);

    // A taken gRPC port aborts startup instead of serving HTTP without it.
    let occupied_grpc = std::net::TcpListener::bind(&addr[5]).unwrap();
    let mut failed = start(&dir, "occupied-grpc", &[], &addr);
    let status = tokio::time::timeout(Duration::from_secs(10), failed.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!status.success());
    assert!(std::fs::read_to_string(&failed.log)
        .unwrap()
        .contains("SPURDB_GRPC_ADDR"));
    assert!(tokio::net::TcpStream::connect(&addr[0]).await.is_err());
    drop(occupied_grpc);
}

#[test]
fn rejects_standalone_ui_and_unknown_arguments() {
    for args in [
        &[
            "start-server",
            "--storage-path",
            "/tmp/x",
            "--services",
            "ui",
        ][..],
        &["start-server", "--storage-path", "/tmp/x", "--services", ""],
        &[
            "start-server",
            "--storage-path",
            "/tmp/x",
            "--services",
            "read",
        ],
        &[
            "start-server",
            "--storage-path",
            "/tmp/x",
            "--unknown",
            "query_service",
        ],
        &["start-server"],
        &["start-server", "--storage-path"],
        &["start-server", "--storage-path", "ftp://host/x"],
        &["--services", "writer"],
        &["sample-traces"],
    ] {
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .args(args)
            .output()
            .unwrap();
        assert!(!result.status.success(), "{args:?}");
    }
}

#[test]
fn spurdb_alone_or_help_prints_usage_without_starting() {
    for args in [&[][..], &["help"], &["--help"], &["-h"]] {
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "{args:?}");
        let out = String::from_utf8_lossy(&result.stdout);
        assert!(
            out.starts_with("Usage: spurdb <command>")
                && out.contains("start-server")
                && out.contains("load-sample-traces"),
            "{args:?}: {out}"
        );
    }
}
