// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Creates the expected traces table in a REST catalog.

use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use spurdb::common::config::Config;
use spurdb::writer::iceberg::IcebergWriter;

type Seen = Arc<Mutex<Vec<Value>>>;

fn not_found(what: &str) -> (StatusCode, Json<Value>) {
    let err = json!({"error": {"message": what, "type": "NoSuchTableException", "code": 404}});
    (StatusCode::NOT_FOUND, Json(err))
}

/// A catalog that has the namespace, lacks the table, and records every
/// create-table body before refusing it.
async fn fake_rest_catalog() -> (String, Seen) {
    let seen: Seen = Arc::default();
    let app = Router::new()
        .route(
            "/v1/config",
            get(|| async { Json(json!({"defaults": {}, "overrides": {}})) }),
        )
        .route(
            "/v1/namespaces/{ns}",
            get(|| async { Json(json!({"namespace": ["spurdb"], "properties": {}})) }),
        )
        .route(
            "/v1/namespaces/{ns}/tables/{table}",
            get(|| async { not_found("no such table") }),
        )
        .route(
            "/v1/namespaces/{ns}/tables",
            post(
                |State(seen): State<Seen>, Json(body): Json<Value>| async move {
                    seen.lock().unwrap().push(body);
                    let err =
                        json!({"error": {"message": "stop", "type": "ServerError", "code": 500}});
                    (StatusCode::INTERNAL_SERVER_ERROR, Json(err))
                },
            ),
        )
        .with_state(Arc::clone(&seen));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (uri, seen)
}

#[tokio::test(flavor = "multi_thread")]
async fn creates_the_expected_traces_table() {
    let (uri, seen) = fake_rest_catalog().await;
    let warehouse = std::env::temp_dir().join("spurdb-rest-create-table");
    let cfg = temp_env::with_vars(
        [
            ("SPURDB_ICEBERG_CATALOG", Some("rest".to_string())),
            ("SPURDB_ICEBERG_CATALOG_URI", Some(uri)),
        ],
        || Config::iceberg_from_env(&format!("file://{}", warehouse.display())),
    )
    .expect("config parses")
    .expect("iceberg configured");

    let err = IcebergWriter::from_config(&cfg)
        .await
        .err()
        .expect("the fake catalog refuses the create");
    assert!(err.to_string().contains("create_table"), "{err}");

    let bodies = seen.lock().unwrap();
    assert_eq!(bodies.len(), 1, "exactly one create-table request");
    assert_eq!(
        bodies[0]["partition-spec"],
        json!({"spec-id": 0, "fields": [
            {"source-id": 4, "field-id": 1000, "name": "start_time_day", "transform": "day"}
        ]})
    );
}
