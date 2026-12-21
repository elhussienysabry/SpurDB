// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! DuckDB over the Iceberg table or the bare-Parquet prefix. Internal: callers see only [`QueryEngine`].

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use iceberg::{Catalog, TableIdent};
use tokio::sync::{mpsc, oneshot};

use super::sql_policy::string_literals;
use super::{QueryEngine, QueryResult, ReadError};
use crate::common::schema::{is_time_column, Kind};

mod cache;
mod gcs;
#[cfg(duckdb_prebuilt_static)]
mod prebuilt;
pub(crate) mod snapshot;

use snapshot::{Published, Refresher, Snapshots};

pub enum Source {
    Iceberg {
        catalog: Arc<dyn Catalog>,
        table: TableIdent,
    },
    Parquet {
        location: String,
    },
}

enum Backing {
    Iceberg(Arc<Snapshots>),
    Parquet { location: String },
}

pub struct DuckDbEngine {
    source: Backing,
    db: Arc<Mutex<duckdb::Connection>>,
    refresh: std::time::Duration,
    _refresher: Option<Refresher>,
    _gcs_token: Option<gcs::TokenRefresher>,
    location: String,
    active: Arc<AtomicUsize>,
}

fn engine_err(e: impl std::fmt::Display) -> ReadError {
    ReadError::Internal(e.to_string())
}

fn from_duckdb_schema(schema: &duckdb::arrow::datatypes::Schema) -> Result<SchemaRef, ReadError> {
    let mut exported = duckdb::arrow::ffi::FFI_ArrowSchema::try_from(schema).map_err(engine_err)?;
    // Arrow's C ABI transfers ownership across the two Rust crate versions.
    let imported =
        unsafe { arrow::ffi::FFI_ArrowSchema::from_raw(std::ptr::from_mut(&mut exported).cast()) };
    Schema::try_from(&imported)
        .map(Arc::new)
        .map_err(engine_err)
}

fn from_duckdb_batch(array: duckdb::arrow::array::StructArray) -> Result<RecordBatch, ReadError> {
    use duckdb::arrow::array::Array;

    let (mut exported_array, mut exported_schema) =
        duckdb::arrow::ffi::to_ffi(&array.to_data()).map_err(engine_err)?;
    // from_raw empties the exporters; only the importers release their buffers.
    let (array, schema) = unsafe {
        (
            arrow::ffi::FFI_ArrowArray::from_raw(std::ptr::from_mut(&mut exported_array).cast()),
            arrow::ffi::FFI_ArrowSchema::from_raw(std::ptr::from_mut(&mut exported_schema).cast()),
        )
    };
    let data = unsafe { arrow::ffi::from_ffi(array, &schema) }.map_err(engine_err)?;
    Ok(RecordBatch::from(arrow::array::StructArray::from(data)))
}

/// Prepare-time errors only: execution errors carry storage paths.
fn bind_err(e: duckdb::Error, hide: &[&str]) -> ReadError {
    let msg = e.to_string();
    let leaks = msg.to_lowercase().contains("duckdb") || hide.iter().any(|h| msg.contains(h));
    for class in ["Parser", "Binder", "Catalog", "Conversion", "Invalid Input"] {
        match msg.strip_prefix(&format!("{class} Error: ")) {
            Some(rest) if !leaks => return ReadError::InvalidQuery(client_text(rest)),
            _ => {}
        }
    }
    ReadError::Internal(msg)
}

fn client_text(msg: &str) -> String {
    let msg = msg.split("\nLINE ").next().unwrap_or_default().trim_end();
    msg.chars().take(MAX_ERROR_CHARS).collect()
}

const MAX_ERROR_CHARS: usize = 300;

fn quote(s: &str) -> String {
    s.replace('\'', "''")
}

struct Active(Arc<AtomicUsize>);

impl Drop for Active {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

type Handle = Arc<Mutex<Option<Arc<duckdb::InterruptHandle>>>>;

/// Dropping it aborts the query. `None` once duckdb-rs has freed the connection.
struct Interrupt(Handle);

impl Drop for Interrupt {
    fn drop(&mut self) {
        if let Some(h) = &*self.0.lock().unwrap_or_else(PoisonError::into_inner) {
            h.interrupt();
        }
    }
}

/// Closes under the handle lock on return, unwind, or never-run.
struct Live {
    conn: Option<duckdb::Connection>,
    handle: Handle,
}

impl Live {
    fn new(conn: duckdb::Connection) -> (Self, Interrupt) {
        let handle: Handle = Arc::new(Mutex::new(Some(conn.interrupt_handle())));
        let interrupt = Interrupt(Arc::clone(&handle));
        (
            Self {
                conn: Some(conn),
                handle,
            },
            interrupt,
        )
    }

    fn conn(&self) -> &duckdb::Connection {
        self.conn.as_ref().expect("taken only in drop")
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        let mut slot = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
        *slot = None;
        drop(self.conn.take());
    }
}

type SchemaTx = oneshot::Sender<Result<SchemaRef, ReadError>>;
type BatchTx = mpsc::Sender<Result<RecordBatch, ReadError>>;

/// Names from DESCRIBE: the LIMIT 0 wrapper renames duplicate columns.
fn plan_schema(
    conn: &duckdb::Connection,
    sql: &str,
    hide: &[&str],
) -> Result<SchemaRef, ReadError> {
    let mut stmt = conn
        .prepare(&format!("SELECT * FROM ({sql}) LIMIT 0"))
        .map_err(|e| bind_err(e, hide))?;
    stmt.stream_arrow([]).map(drop).map_err(engine_err)?;
    let typed = from_duckdb_schema(stmt.schema().as_ref())?;
    while stmt.step().map_err(engine_err)?.is_some() {}
    drop(stmt);
    let mut describe = conn
        .prepare(&format!("DESCRIBE {sql}"))
        .map_err(|e| bind_err(e, hide))?;
    let names = describe
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(engine_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(engine_err)?;
    if names.len() != typed.fields().len() {
        return Err(ReadError::Internal(
            "DESCRIBE and the result disagree on arity".into(),
        ));
    }
    let fields: Vec<Field> = typed
        .fields()
        .iter()
        .zip(names)
        .map(|(f, name)| f.as_ref().clone().with_name(name))
        .collect();
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        typed.metadata().clone(),
    )))
}

enum View {
    Iceberg(Arc<Published>),
    Parquet { glob: String },
}

impl View {
    fn sql(&self, conn: &duckdb::Connection) -> Result<String, ReadError> {
        let body = match self {
            Self::Iceberg(published) => published.body.clone(),
            Self::Parquet { glob } => {
                let files: i64 = conn
                    .query_row(
                        &format!("SELECT count(*) FROM glob('{}')", quote(glob)),
                        [],
                        |r| r.get(0),
                    )
                    .map_err(engine_err)?;
                // read_parquet refuses an empty glob.
                if files == 0 {
                    empty_traces()
                } else {
                    let unsupported: u64 = conn.query_row(
                        &format!("SELECT count(*) FROM parquet_kv_metadata('{}') WHERE decode(key) = '{}' AND (value IS NULL OR decode(value) <> 'V1')", quote(glob), crate::common::schema::VERSION_METADATA_KEY),
                        [], |row| row.get(0),
                    ).map_err(engine_err)?;
                    if unsupported > 0 {
                        return Err(ReadError::Rejected(
                            "unsupported trace schema version in Parquet data".into(),
                        ));
                    }
                    let scan = format!(
                        "SELECT * FROM read_parquet('{}', union_by_name = false, hive_partitioning = false)",
                        quote(glob)
                    );
                    with_derived(&scan)
                }
            }
        };
        Ok(format!("CREATE OR REPLACE TEMP VIEW traces AS {body};"))
    }

    fn bind(&self, conn: &duckdb::Connection) -> Result<(), ReadError> {
        conn.execute_batch(&self.sql(conn)?).map_err(engine_err)
    }

    fn bind_shape(&self, conn: &duckdb::Connection) -> Result<(), ReadError> {
        match self {
            Self::Iceberg(published) => conn
                .execute_batch(&format!(
                    "CREATE OR REPLACE TEMP VIEW traces AS {};",
                    published.shape
                ))
                .map_err(engine_err),
            Self::Parquet { .. } => self.bind(conn),
        }
    }
}

fn duck_type(name: &str, kind: Kind) -> &'static str {
    match kind {
        Kind::Str | Kind::JsonMap => "VARCHAR",
        Kind::Bool => "BOOLEAN",
        Kind::I64 if is_time_column(name) => "TIMESTAMP",
        Kind::I64 => "BIGINT",
        Kind::StrList => "VARCHAR[]",
        Kind::StrMap => "MAP(VARCHAR, VARCHAR)",
    }
}

const USAGE_INPUT_KEYS: &[&str] = &["input", "prompt_tokens", "input_tokens"];
const USAGE_OUTPUT_KEYS: &[&str] = &["output", "completion_tokens", "output_tokens"];
const DERIVED_COLUMNS: &[&str] = &["usage_input", "usage_output", "usage_total", "cost_total"];

fn json_number(v: &str) -> String {
    format!("json_type({v}) IN ('BIGINT', 'UBIGINT', 'DOUBLE')")
}

fn first_number(col: &str, keys: &[&str]) -> String {
    let picks: Vec<String> = keys
        .iter()
        .map(|k| {
            let path = format!("{col}, '$.{k}'");
            format!(
                "CASE WHEN {} THEN TRY_CAST(json_extract({path}) AS DOUBLE) END",
                json_number(&path)
            )
        })
        .collect();
    format!(
        "CASE WHEN json_valid({col}) THEN coalesce({}) END",
        picks.join(", ")
    )
}

fn total_number(col: &str) -> String {
    let total = format!("{col}, '$.total'");
    format!(
        "CASE WHEN json_valid({col}) THEN CASE WHEN json_type({col}) = 'OBJECT' THEN coalesce(\
         CASE WHEN {t} THEN TRY_CAST(json_extract({total}) AS DOUBLE) END, \
         list_sum(list_transform(map_values(json_transform({col}, '\"MAP(VARCHAR,JSON)\"')), \
         lambda v: CASE WHEN {n} THEN TRY_CAST(v AS DOUBLE) END))) END END",
        t = json_number(&total),
        n = json_number("v"),
    )
}

fn with_derived(body: &str) -> String {
    let usage = "provided_usage_details";
    let cost = "provided_cost_details";
    let derived = [
        first_number(usage, USAGE_INPUT_KEYS),
        first_number(usage, USAGE_OUTPUT_KEYS),
        total_number(usage),
        total_number(cost),
    ];
    let cols: Vec<String> = derived
        .iter()
        .zip(DERIVED_COLUMNS)
        .map(|(sql, name)| format!("{sql} AS {name}"))
        .collect();
    format!("SELECT *, {} FROM ({body})", cols.join(", "))
}

fn empty_traces() -> String {
    let cols: Vec<String> = crate::common::schema::v1()
        .iter()
        .map(|(name, kind)| {
            format!(
                "CAST(NULL AS {}) AS \"{}\"",
                duck_type(name, *kind),
                name.replace('"', "\"\"")
            )
        })
        .chain(
            DERIVED_COLUMNS
                .iter()
                .map(|n| format!("CAST(NULL AS DOUBLE) AS {n}")),
        )
        .collect();
    format!("SELECT {} WHERE false", cols.join(", "))
}

fn run(
    conn: &duckdb::Connection,
    sql: &str,
    schema_only: bool,
    view: &View,
    hide: &[&str],
    schema_tx: SchemaTx,
    tx: BatchTx,
) {
    let iceberg = matches!(view, View::Iceberg(_));
    let bound = if schema_only || iceberg {
        view.bind_shape(conn)
    } else {
        view.bind(conn)
    };
    if let Err(e) = bound {
        let _ = schema_tx.send(Err(e));
        return;
    }
    if schema_only {
        let _ = schema_tx.send(plan_schema(conn, sql, hide));
        return;
    }
    if iceberg {
        // The volatile placeholder forces one rebind against this query's pinned snapshot.
        if let Err(e) = conn.execute_batch("CREATE OR REPLACE TEMP TABLE spans_shape AS SELECT * FROM traces LIMIT 0; CREATE OR REPLACE TEMP VIEW traces AS SELECT s.* FROM (SELECT current_database() AS g) p LEFT JOIN temp.spans_shape s ON true WHERE error('spurdb placeholder executed in ' || g) IS NULL;").map_err(engine_err) {
            let _ = schema_tx.send(Err(e));
            return;
        }
    }
    let mut stmt = match conn.prepare(sql) {
        Ok(s) => s,
        Err(e) => {
            let _ = schema_tx.send(Err(bind_err(e, hide)));
            return;
        }
    };
    if iceberg {
        if let Err(e) = view.bind(conn) {
            let _ = schema_tx.send(Err(e));
            return;
        }
    }
    if let Err(e) = stmt.stream_arrow([]).map(drop) {
        let _ = schema_tx.send(Err(engine_err(e)));
        return;
    }
    let schema = from_duckdb_schema(stmt.schema().as_ref());
    let failed = schema.is_err();
    if schema_tx.send(schema).is_err() || failed {
        return;
    }
    loop {
        let item = match stmt.step() {
            Ok(Some(array)) => from_duckdb_batch(array),
            Ok(None) => return,
            Err(e) => Err(engine_err(e)),
        };
        let stop = item.is_err();
        if tx.blocking_send(item).is_err() || stop {
            return;
        }
    }
}

fn explain_plan(
    conn: &duckdb::Connection,
    sql: &str,
    view: &View,
    hide: &[&str],
) -> Result<String, ReadError> {
    view.bind(conn)?;
    // JSON, not the box: the box wraps paths mid-token.
    let mut stmt = conn
        .prepare(&format!("EXPLAIN (FORMAT JSON) {sql}"))
        .map_err(|e| bind_err(e, hide))?;
    let rows = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .map_err(engine_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(engine_err)?;
    // Optimized plans fold in table-wide statistics.
    let plan = rows
        .into_iter()
        .find_map(|(key, plan)| (key == "logical_plan").then_some(plan))
        .ok_or_else(|| {
            ReadError::Internal("EXPLAIN returned no unoptimized logical plan".into())
        })?;
    render_plan(&plan)
}

fn render_plan(json: &str) -> Result<String, ReadError> {
    let nodes: serde_json::Value = serde_json::from_str(json).map_err(engine_err)?;
    let mut out = String::new();
    render_nodes(&nodes, 0, &mut out)?;
    Ok(out.trim_end().to_string())
}

fn render_nodes(
    nodes: &serde_json::Value,
    depth: usize,
    out: &mut String,
) -> Result<(), ReadError> {
    use serde_json::Value;
    // Any other shape may be a statistic: refuse.
    let bad = || ReadError::Internal("unexpected EXPLAIN JSON shape".into());
    let text = |v: &Value| match v {
        Value::String(s) => Some(s.clone()),
        _ => None,
    };
    for node in nodes.as_array().ok_or_else(bad)? {
        let pad = "  ".repeat(depth);
        let name = node.get("name").and_then(Value::as_str).ok_or_else(bad)?;
        out.push_str(&format!("{pad}{name}\n"));
        if let Some(info) = node.get("extra_info") {
            for (key, value) in info.as_object().ok_or_else(bad)? {
                if key.to_ascii_lowercase().contains("cardinality") {
                    continue;
                }
                let value = match value {
                    Value::Array(items) => items
                        .iter()
                        .map(|v| text(v).ok_or_else(bad))
                        .collect::<Result<Vec<_>, _>>()?
                        .join(", "),
                    other => text(other).ok_or_else(bad)?,
                };
                if !value.is_empty() {
                    out.push_str(&format!("{pad}  {key}: {value}\n"));
                }
            }
        }
        if let Some(children) = node.get("children") {
            render_nodes(children, depth + 1, out)?;
        }
    }
    Ok(())
}

const SCAN_FUNCTIONS: &[&str] = &["ICEBERG_SCAN", "READ_PARQUET", "PARQUET_SCAN"];

fn ends_path(c: char) -> bool {
    c.is_whitespace() || matches!(c, '\'' | '"' | ',' | ']' | ')' | '│' | '┃')
}

fn tilde_digit(s: &str) -> Option<usize> {
    s.as_bytes()
        .windows(2)
        .position(|w| w[0] == b'~' && w[1].is_ascii_digit())
}

/// Estimates are table-wide, not the query's.
fn strip_estimates(plan: &str) -> String {
    let mut out = plan
        .lines()
        .filter(|l| !l.to_ascii_lowercase().contains("estimated cardinality"))
        .collect::<Vec<_>>()
        .join("\n");
    while let Some(at) = tilde_digit(&out) {
        let rest = &out[at + 1..];
        let mut end = at
            + 1
            + rest
                .find(|c: char| !(c.is_ascii_digit() || c == ',' || c == '.'))
                .unwrap_or(rest.len());
        if let Some(unit) = [" rows", " row"]
            .iter()
            .find(|u| out[end..].starts_with(*u))
        {
            end += unit.len();
        }
        out.replace_range(at..end, &" ".repeat(end - at));
    }
    out
}

/// Anything path- or engine-shaped that survives is `Internal`: the plan is client-visible.
fn redact(plan: &str, hide: &[&str], location: &str, sql: &str) -> Result<String, ReadError> {
    let mut prefixes: Vec<String> = hide
        .iter()
        .chain([&location])
        .flat_map(|h| {
            let bare = h.trim_start_matches("file://");
            [bare.to_string(), format!("file://{bare}")]
        })
        .filter(|p| !p.is_empty())
        .collect();
    // Longest first, so `file://x` is not left as `file://traces`.
    prefixes.sort_by_key(|p| std::cmp::Reverse(p.len()));
    let mut out = strip_estimates(plan);
    for p in &prefixes {
        while let Some(at) = out.find(p.as_str()) {
            let end = out[at..].find(ends_path).map_or(out.len(), |n| at + n);
            out.replace_range(at..end, "traces");
        }
    }
    for f in SCAN_FUNCTIONS {
        // ASCII uppercasing keeps byte offsets.
        while let Some(at) = out.to_ascii_uppercase().find(f) {
            out.replace_range(at..at + f.len(), "SCAN traces");
        }
    }
    let lower = out.to_lowercase();
    let bare = location.trim_start_matches("file://");
    let mut quoted: Vec<String> = string_literals(sql)
        .iter()
        .flat_map(|l| std::iter::once(l.as_str()).chain(l.split('%')))
        .filter(|p| !p.is_empty())
        .map(|p| format!("'{p}'"))
        .collect();
    quoted.sort_by_key(|q| std::cmp::Reverse(q.len()));
    let mut unquoted = out.clone();
    for q in &quoted {
        unquoted = unquoted.replace(q.as_str(), "''");
    }
    let path_start = unquoted
        .as_bytes()
        .windows(2)
        .any(|w| w[0] == b'/' && (w[1].is_ascii_alphanumeric() || matches!(w[1], b'_' | b'.')));
    let leaks = ["duckdb", "metadata.json", ".parquet"]
        .iter()
        .any(|m| lower.contains(m))
        || unquoted.contains("://")
        || (!bare.is_empty() && out.contains(bare))
        || path_start
        || tilde_digit(&out).is_some()
        || lower.contains("estimated cardinality");
    if leaks {
        return Err(ReadError::Internal(format!(
            "EXPLAIN output still names the engine or a path after redaction: {out}"
        )));
    }
    Ok(out)
}

type Batches = mpsc::Receiver<Result<RecordBatch, ReadError>>;

fn unsupported_store() -> ReadError {
    ReadError::Internal("the query service reads local paths, s3:// and gs:// only".into())
}

fn parquet_location(raw: &str) -> Result<String, ReadError> {
    let raw = raw.trim().trim_end_matches('/');
    if raw.starts_with("s3://") || gcs::is_gcs(raw) {
        return Ok(raw.to_string());
    }
    if raw.contains("://") && !raw.starts_with("file://") {
        return Err(unsupported_store());
    }
    let path = std::fs::canonicalize(raw.trim_start_matches("file://")).map_err(engine_err)?;
    path.to_str()
        .map(str::to_string)
        .ok_or_else(|| ReadError::Internal("the Parquet location is not UTF-8".into()))
}

const S3_SECRET: &str = "CREATE SECRET (TYPE s3, PROVIDER credential_chain, REFRESH auto)";

fn tls_certificate_file() -> Option<String> {
    std::env::var("SSL_CERT_FILE")
        .ok()
        .into_iter()
        .chain(
            [
                "/etc/ssl/certs/ca-certificates.crt",
                "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
                "/etc/pki/tls/certs/ca-bundle.crt",
                "/etc/ssl/ca-bundle.pem",
                "/etc/ssl/cert.pem",
            ]
            .into_iter()
            .map(str::to_owned),
        )
        .find_map(|path| {
            let path = std::fs::canonicalize(path).ok()?;
            if !path.is_file() {
                return None;
            }
            path.into_os_string().into_string().ok()
        })
}

fn allow_tls_certificate(conn: &duckdb::Connection, file: &str) -> Result<(), ReadError> {
    let file = quote(file);
    conn.execute_batch(&format!(
        "SET GLOBAL enable_server_cert_verification = true; SET GLOBAL ca_cert_file = '{file}'; SET allowed_paths = ['{file}'];"
    ))
    .map_err(engine_err)
}

impl DuckDbEngine {
    #[cfg(any(test, feature = "test-util"))]
    pub async fn iceberg(catalog: Arc<dyn Catalog>, table: TableIdent) -> Result<Self, ReadError> {
        Self::new(Source::Iceberg { catalog, table }).await
    }

    pub async fn new_with_schema(
        source: Source,
        version: crate::common::schema::SchemaVersion,
    ) -> Result<Self, ReadError> {
        match version {
            crate::common::schema::SchemaVersion::V1 => Self::new(source).await,
        }
    }

    pub async fn new(source: Source) -> Result<Self, ReadError> {
        let (source, location, allowed) = match source {
            Source::Iceberg { catalog, table } => {
                let location = catalog
                    .load_table(&table)
                    .await
                    .map_err(engine_err)?
                    .metadata()
                    .location()
                    .to_string();
                let allowed = location.clone();
                (Source::Iceberg { catalog, table }, location, allowed)
            }
            Source::Parquet { location } => {
                let location = parquet_location(&location)?;
                let allowed = format!("{location}/");
                (
                    Source::Parquet {
                        location: location.clone(),
                    },
                    location,
                    allowed,
                )
            }
        };
        let conn = duckdb::Connection::open_in_memory().map_err(engine_err)?;
        let format = match &source {
            Source::Iceberg { .. } => "iceberg",
            Source::Parquet { .. } => "parquet",
        };
        // ponytail: extensions download at startup; bake them into the image.
        // GLOBAL because query connections are clones, which a session SET misses.
        conn.execute_batch(&format!(
            "SET allow_persistent_secrets = false; INSTALL {format}; LOAD {format}; INSTALL icu; LOAD icu; INSTALL json; LOAD json; SET GLOBAL TimeZone = 'UTC'; SET GLOBAL threads = {};",
            crate::common::compute_resources::available_cores().get()
        ))
        .map_err(engine_err)?;

        let mut allowed_directories = vec![allowed];
        let mut gcs_credentials = None;
        let path_style = crate::common::config::on_off("SPURDB_S3_PATH_STYLE_ACCESS", false)
            .map_err(engine_err)?;
        if location.starts_with("s3://") {
            let path_style_sql = if path_style {
                " SET GLOBAL s3_url_style = 'path';"
            } else {
                ""
            };
            conn.execute_batch(&format!(
                "INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws; SET GLOBAL enable_server_cert_verification = true;{path_style_sql} {S3_SECRET};"
            ))
            .map_err(engine_err)?;
            // DuckDB 2.0 also restricts the CA bundle read used to verify S3 TLS.
            if let Some(file) = tls_certificate_file() {
                allow_tls_certificate(&conn, &file)?;
            }
        } else if gcs::is_gcs(&location) {
            conn.execute_batch(
                "INSTALL httpfs; LOAD httpfs; SET GLOBAL enable_server_cert_verification = true;",
            )
            .map_err(engine_err)?;
            if let Some(file) = tls_certificate_file() {
                allow_tls_certificate(&conn, &file)?;
            }
            let credentials = gcs::Credentials::for_location(&location)?;
            credentials.install(&conn).await?;
            gcs_credentials = Some(credentials);
        } else if location.contains("://") && !location.starts_with("file://") {
            return Err(unsupported_store());
        }

        if let Some(cache) = cache::configure(&conn)? {
            allowed_directories.push(format!("{cache}/"));
        }

        // Must precede the lock: once external access is off it cannot widen.
        let allowed_directories = allowed_directories
            .iter()
            .map(|p| format!("'{}'", quote(p)))
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute_batch(&format!(
            "SET allowed_directories = [{allowed_directories}];
             SET GLOBAL explain_output = 'all';
             SET enable_external_access = false;
             SET lock_configuration = true;"
        ))
        .map_err(engine_err)?;
        let db = Arc::new(Mutex::new(conn));
        let gcs_token = gcs_credentials.map(|c| c.refresh(Arc::clone(&db)));
        let refresh = std::time::Duration::from_millis(
            crate::common::config::parse_or_zero("SPURDB_QUERY_CATALOG_PRE_FETCH_MS", 1_000)
                .map_err(engine_err)?,
        );
        let (source, refresher) = match source {
            Source::Iceberg { catalog, table } => {
                let snapshots = Arc::new(Snapshots::new(catalog, table, Arc::clone(&db)));
                snapshots.reload().await?;
                let refresher = (!refresh.is_zero()).then(|| snapshots.refresh(refresh));
                (Backing::Iceberg(snapshots), refresher)
            }
            Source::Parquet { location } => (Backing::Parquet { location }, None),
        };
        Ok(Self {
            source,
            db,
            refresh,
            _refresher: refresher,
            _gcs_token: gcs_token,
            location,
            active: Arc::default(),
        })
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn active_queries(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    async fn view(&self) -> Result<View, ReadError> {
        match &self.source {
            Backing::Iceberg(snapshots) => {
                let published = if self.refresh.is_zero() {
                    snapshots.reload().await?
                } else {
                    snapshots.current()?
                };
                Ok(View::Iceberg(published))
            }
            Backing::Parquet { location } => Ok(View::Parquet {
                glob: format!("{location}/date=*/traces-*.parquet"),
            }),
        }
    }

    async fn job(&self) -> Result<(Job, Interrupt), ReadError> {
        let view = self.view().await?;
        let conn = self.db.lock().unwrap().try_clone().map_err(engine_err)?;
        let (live, interrupt) = Live::new(conn);
        // DuckDB echoes a path both with and without `file://`.
        let hide = match &view {
            View::Iceberg(published) => [published.metadata.clone(), self.location.clone()]
                .map(|p| p.trim_start_matches("file://").to_string()),
            View::Parquet { .. } => [self.location.clone(), format!("file://{}", self.location)],
        };
        self.active.fetch_add(1, Ordering::SeqCst);
        let guard = Active(Arc::clone(&self.active));
        let job = Job {
            live,
            view,
            hide,
            _guard: guard,
        };
        Ok((job, interrupt))
    }

    async fn start(
        &self,
        sql: String,
        schema_only: bool,
    ) -> Result<(SchemaRef, Batches, Interrupt), ReadError> {
        let (job, interrupt) = self.job().await?;
        let (schema_tx, schema_rx) = oneshot::channel();
        let (tx, rx) = mpsc::channel(2);
        tokio::task::spawn_blocking(move || {
            let hide = job.hide.each_ref().map(String::as_str);
            run(
                job.live.conn(),
                &sql,
                schema_only,
                &job.view,
                &hide,
                schema_tx,
                tx,
            );
        });
        let schema = schema_rx
            .await
            .map_err(|_| ReadError::Internal("query thread exited before its schema".into()))??;
        Ok((schema, rx, interrupt))
    }
}

struct Job {
    live: Live,
    view: View,
    hide: [String; 2],
    _guard: Active,
}

#[async_trait::async_trait]
impl QueryEngine for DuckDbEngine {
    async fn schema(&self, sql: &str) -> Result<SchemaRef, ReadError> {
        Ok(self.start(sql.to_string(), true).await?.0)
    }

    async fn query(&self, sql: &str) -> Result<QueryResult, ReadError> {
        let (schema, rx, interrupt) = self.start(sql.to_string(), false).await?;
        let batches = futures::stream::unfold((rx, interrupt), |(mut rx, i)| async move {
            rx.recv().await.map(|b| (b, (rx, i)))
        })
        .boxed();
        Ok(QueryResult { schema, batches })
    }

    async fn explain(&self, sql: &str) -> Result<String, ReadError> {
        // Held across the await: a dropped caller interrupts the plan.
        let (job, _interrupt) = self.job().await?;
        let sql = sql.to_string();
        let location = self.location.clone();
        let (tx, rx) = oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let hide = job.hide.each_ref().map(String::as_str);
            let plan = explain_plan(job.live.conn(), &sql, &job.view, &hide);
            let _ = tx.send(plan.and_then(|p| redact(&p, &hide, &location, &sql)));
        });
        rx.await
            .map_err(|_| ReadError::Internal("query thread exited before its plan".into()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    #[test]
    fn s3_path_style_access_reaches_duckdb_only_when_on() {
        const MARKER: &str = "SPURDB_TEST_S3_PATH_STYLE_CHILD";
        const COMPLETED: &str = "isolated s3 path style completed";
        if std::env::var(MARKER).is_ok() {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let engine = DuckDbEngine::new(Source::Parquet {
                    location: "s3://bucket/prefix".into(),
                })
                .await
                .unwrap();
                let conn = engine.db.lock().unwrap().try_clone().unwrap();
                let style: String = conn
                    .query_row("SELECT current_setting('s3_url_style')", [], |r| r.get(0))
                    .unwrap();
                let want = if std::env::var("SPURDB_S3_PATH_STYLE_ACCESS").as_deref() == Ok("on") {
                    "path"
                } else {
                    "vhost"
                };
                assert_eq!(style, want);
            });
            println!("{COMPLETED}");
            return;
        }
        for value in [None, Some("on"), Some("off")] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "query_service::duckdb_engine::tests::s3_path_style_access_reaches_duckdb_only_when_on",
                    "--nocapture",
                ])
                .env(MARKER, "1")
                .env("SPURDB_QUERY_FILE_CACHING_ENABLED", "off")
                .env("AWS_ACCESS_KEY_ID", "test")
                .env("AWS_SECRET_ACCESS_KEY", "test")
                .env("AWS_REGION", "us-east-1")
                .env_remove("AWS_PROFILE");
            match value {
                Some(value) => {
                    child.env("SPURDB_S3_PATH_STYLE_ACCESS", value);
                }
                None => {
                    child.env_remove("SPURDB_S3_PATH_STYLE_ACCESS");
                }
            }
            let output = child.output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains(COMPLETED),
                "{value:?}: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn bundled_duckdb_version() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        let version: String = conn
            .query_row("SELECT version()", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, "v2.0.1");
    }

    // DuckDB 2.0.0 held every file it read ahead open, two fds each, and failed this under macOS's default 256 (#64).
    #[test]
    fn a_full_scan_of_many_files_fits_a_256_soft_fd_limit() {
        const CHILD: &str = "SPURDB_TEST_FD_LIMIT_SCAN_DIR";
        const FILES: usize = 512;
        if let Some(dir) = std::env::var_os(CHILD) {
            let glob = std::path::Path::new(&dir).join("*.parquet");
            let conn = duckdb::Connection::open_in_memory().unwrap();
            let rows: i64 = conn
                .query_row(
                    &format!("SELECT count(*) FROM read_parquet('{}')", glob.display()),
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(rows, FILES as i64 * 10);
            return;
        }
        let dir = std::env::temp_dir().join(format!("spurdb-fd-limit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let conn = duckdb::Connection::open_in_memory().unwrap();
        for i in 0..FILES {
            conn.execute_batch(&format!(
                "COPY (SELECT range AS i, 'span' || range AS name FROM range(10)) TO '{}' (FORMAT parquet)",
                dir.join(format!("{i}.parquet")).display()
            ))
            .unwrap();
        }
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
            0
        );
        let low = libc::rlimit {
            rlim_cur: 256.min(limit.rlim_max),
            rlim_max: limit.rlim_max,
        };
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "query_service::duckdb_engine::tests::a_full_scan_of_many_files_fits_a_256_soft_fd_limit",
                "--test-threads=1",
            ])
            .env(CHILD, &dir);
        use std::os::unix::process::CommandExt;
        unsafe {
            child.pre_exec(move || {
                if libc::setrlimit(libc::RLIMIT_NOFILE, &low) == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::last_os_error())
                }
            });
        }
        let out = child.output().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "{stdout}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            stdout.contains("1 passed"),
            "child did not run the test: {stdout}"
        );
    }

    #[test]
    fn schema_planning_closes_its_result_before_describe() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        let schema = plan_schema(&conn, "SELECT 42 AS value", &[]).unwrap();
        assert_eq!(schema.fields()[0].name(), "value");
        let value: i32 = conn.query_row("SELECT 99", [], |r| r.get(0)).unwrap();
        assert_eq!(value, 99);
    }

    #[test]
    fn derived_totals_work_with_duckdb_2_lambda_syntax() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("INSTALL json; LOAD json;").unwrap();
        for (json, expected) in [
            (r#"{"input":2,"output":3}"#, Some(5.0)),
            (r#"{"total":10,"input":2}"#, Some(10.0)),
            (r#"{"string":"3","number":1}"#, Some(1.0)),
            ("invalid", None),
        ] {
            let sql = format!(
                "SELECT {} FROM (SELECT '{}' AS v)",
                total_number("v"),
                quote(json)
            );
            let actual: Option<f64> = conn.query_row(&sql, [], |r| r.get(0)).unwrap();
            assert_eq!(actual, expected, "{json}");
        }
    }

    #[test]
    fn tls_certificate_allowlist_keeps_verification_and_blocks_other_files() {
        let dir = std::env::temp_dir().join(format!(
            "spurdb-tls-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let ca = dir.join("ca.pem");
        let other = dir.join("other.txt");
        std::fs::write(&ca, "certificate fixture").unwrap();
        std::fs::write(&other, "private fixture").unwrap();
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("INSTALL httpfs; LOAD httpfs;").unwrap();
        allow_tls_certificate(&conn, ca.to_str().unwrap()).unwrap();
        conn.execute_batch("SET enable_external_access = false; SET lock_configuration = true;")
            .unwrap();
        let verify: bool = conn
            .query_row(
                "SELECT current_setting('enable_server_cert_verification')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(verify);
        let path: String = conn
            .query_row("SELECT current_setting('ca_cert_file')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            std::path::Path::new(&path),
            std::fs::canonicalize(&ca).unwrap()
        );
        let allowed = conn
            .query_row(
                &format!(
                    "SELECT count(*) FROM read_blob('{}')",
                    quote(ca.to_str().unwrap())
                ),
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(allowed, 1);
        assert!(conn
            .query_row(
                &format!(
                    "SELECT count(*) FROM read_blob('{}')",
                    quote(other.to_str().unwrap())
                ),
                [],
                |r| r.get::<_, i64>(0)
            )
            .is_err());
        drop(conn);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn arrow_bridge_preserves_schema_metadata() {
        let schema = duckdb::arrow::datatypes::Schema::new_with_metadata(
            vec![duckdb::arrow::datatypes::Field::new(
                "value",
                duckdb::arrow::datatypes::DataType::Int64,
                true,
            )],
            [("source".to_string(), "duckdb".to_string())],
        );
        let imported = from_duckdb_schema(&schema).unwrap();
        assert_eq!(
            imported.fields()[0].as_ref(),
            &Field::new("value", arrow::datatypes::DataType::Int64, true)
        );
        assert_eq!(
            imported.metadata().get("source").map(String::as_str),
            Some("duckdb")
        );
        assert_eq!(imported.metadata().len(), 1);
    }

    #[test]
    fn arrow_bridge_preserves_nested_values_and_shares_buffers() {
        use duckdb::arrow::array::{
            ArrayRef, Int64Array, ListArray, StringArray, StructArray, TimestampMicrosecondArray,
        };
        use duckdb::arrow::datatypes::{Field as DuckField, Int32Type};

        let numbers = Arc::new(Int64Array::from(vec![Some(-7), None, Some(i64::MAX)]));
        let pointer = numbers.values().as_ptr();
        let arrays: Vec<ArrayRef> = vec![
            numbers,
            Arc::new(StringArray::from(vec![Some("hello"), None, Some("λ")])),
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1), None]),
                None,
                Some(vec![]),
            ])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(123), None, Some(456)])
                    .with_timezone("UTC"),
            ),
        ];
        let fields: Vec<_> = ["number", "text", "items", "time"]
            .into_iter()
            .zip(&arrays)
            .map(|(n, a)| Arc::new(DuckField::new(n, a.data_type().clone(), true)))
            .collect();
        let input = StructArray::new(fields.into(), arrays, None);
        let expected_schema = from_duckdb_schema(
            duckdb::arrow::record_batch::RecordBatch::from(&input)
                .schema()
                .as_ref(),
        )
        .unwrap();
        let batch = from_duckdb_batch(input).unwrap();
        assert_eq!(batch.schema(), expected_schema);
        assert_eq!(batch.num_rows(), 3);
        let imported = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(imported.values().as_ptr(), pointer);
        assert_eq!(
            imported,
            &arrow::array::Int64Array::from(vec![Some(-7), None, Some(i64::MAX)])
        );
        let text = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(
            text,
            &arrow::array::StringArray::from(vec![Some("hello"), None, Some("λ")])
        );
        let list = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::ListArray>()
            .unwrap();
        assert_eq!(
            list,
            &arrow::array::ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>(
                vec![Some(vec![Some(1), None]), None, Some(vec![])]
            )
        );
        let time = batch
            .column(3)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(
            time,
            &arrow::array::TimestampMicrosecondArray::from(vec![Some(123), None, Some(456)])
                .with_timezone("UTC")
        );
    }

    fn slot_is_none(i: &Interrupt) -> bool {
        i.0.lock().unwrap_or_else(|p| p.into_inner()).is_none()
    }

    #[test]
    fn the_s3_secret_refreshes_its_credentials() {
        // DuckDB 2.0.1 redacts refresh_info; only that field is printed, never the credentials.
        let cfg = duckdb::Config::default()
            .with("allow_unredacted_secrets", "true")
            .unwrap();
        let c = duckdb::Connection::open_in_memory_with_flags(cfg).unwrap();
        c.execute_batch("INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws;")
            .unwrap();
        let sql = S3_SECRET.replacen("credential_chain", "credential_chain, VALIDATION 'none'", 1);
        c.execute_batch(&sql).unwrap();
        let s: String = c
            .query_row(
                "SELECT secret_string FROM duckdb_secrets(redact := false) WHERE type = 's3' AND provider = 'credential_chain'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let refresh = s
            .split(';')
            .find(|kv| kv.starts_with("refresh_info="))
            .unwrap_or("no refresh_info");
        assert!(refresh.contains("'refresh': auto"), "{refresh}");
    }

    #[test]
    fn a_panicking_query_thread_still_closes_under_the_lock() {
        let (live, interrupt) = Live::new(duckdb::Connection::open_in_memory().unwrap());
        let res = catch_unwind(AssertUnwindSafe(move || {
            let _live = live;
            panic!("query thread");
        }));
        assert!(res.is_err());
        assert!(slot_is_none(&interrupt), "slot must clear on unwind");
        drop(interrupt);
    }

    #[test]
    fn a_never_run_query_thread_still_closes_under_the_lock() {
        let (live, interrupt) = Live::new(duckdb::Connection::open_in_memory().unwrap());
        drop(live);
        assert!(slot_is_none(&interrupt));
        drop(interrupt);
    }

    #[test]
    fn a_poisoned_slot_does_not_panic_either_drop() {
        let (live, interrupt) = Live::new(duckdb::Connection::open_in_memory().unwrap());
        let slot = Arc::clone(&interrupt.0);
        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _g = slot.lock().unwrap();
            panic!("poison");
        }));
        assert!(slot.is_poisoned());
        drop(live);
        assert!(slot_is_none(&interrupt));
        drop(interrupt);
    }

    const LOC: &str = "/data/wh/spurdb/traces";

    fn redacted(plan: &str) -> Result<String, ReadError> {
        redacted_for(plan, "SELECT 1")
    }

    fn redacted_for(plan: &str, sql: &str) -> Result<String, ReadError> {
        let meta = format!("{LOC}/metadata/00001-abc.metadata.json");
        redact(plan, &[&meta, LOC], &format!("file://{LOC}"), sql)
    }

    #[test]
    fn redact_rewrites_every_path_under_the_location_and_the_scan_names() {
        let plan = format!(
            "│ ICEBERG_SCAN │\n│ read_parquet │\nFile: {LOC}/data/00000-0-a.parquet\n\
             Files: ['file://{LOC}/data/b.parquet', {LOC}/metadata/00001-abc.metadata.json]\n\
             │ PARQUET_SCAN ││ file_row_number │"
        );
        let out = redacted(&plan).expect("redacted");
        assert_eq!(
            out,
            "│ SCAN traces │\n│ SCAN traces │\nFile: traces\n\
             Files: ['traces', traces]\n\
             │ SCAN traces ││ file_row_number │"
        );
    }

    #[test]
    fn redact_fails_closed_on_anything_it_could_not_rewrite() {
        for plan in [
            format!("│ {} │\n│ {} │", &LOC[..10], &LOC[10..]),
            "Function: DUCKDB_INTERNAL".to_string(),
            "s3://other-bucket/x".to_string(),
            "│ 00001-abc.metadata.json │".to_string(),
            "│ 00000-0-a.parquet │".to_string(),
            "│ /etc/other │".to_string(),
        ] {
            assert!(
                matches!(redacted(&plan), Err(ReadError::Internal(_))),
                "must fail closed: {plan}"
            );
        }
        let plain = "│ PROJECTION │\n│ (a / 2) │";
        assert_eq!(redacted(plain).unwrap(), plain);
    }

    #[test]
    fn redact_strips_every_estimate_and_keeps_the_box_width() {
        let plan =
            "│ ~2,622 rows │\n│   ~1 row    │\n│ Estimated Cardinality: 13110 │\n│ PROJECTION │";
        let out = redacted(plan).expect("redacted");
        assert_eq!(out, "│             │\n│             │\n│ PROJECTION │");
    }

    #[test]
    fn a_quoted_literal_from_the_query_is_not_a_path() {
        let sql = "SELECT * FROM traces WHERE name = 'GET /api/x' AND name LIKE '%/v1/%'";
        let plan = "│ name='GET /api/x' │\n│ contains(name, '/v1/') │";
        assert_eq!(
            redacted_for(plan, sql).unwrap(),
            plan,
            "output is unchanged"
        );
        for plan in [
            format!("{plan}\n│ /etc/other │"),
            "│ name='/' │\n│ /Users/one │".to_string(),
        ] {
            assert!(
                matches!(
                    redacted_for(&plan, "SELECT 1 WHERE a = '/' OR b = 'GET /api/x'"),
                    Err(ReadError::Internal(_))
                ),
                "must fail closed: {plan}"
            );
        }
    }

    #[test]
    fn a_url_literal_from_the_query_is_not_a_leak_but_an_engine_url_is() {
        let sql = "SELECT * FROM traces WHERE name = 'https://api.example.com/v1/x'";
        let plan = "│ name='https://api.example.com/v1/x' │";
        assert_eq!(redacted_for(plan, sql).unwrap(), plan);
        for plan in [
            format!("{plan}\n│ s3://bucket/spurdb/spans-1.bin │"),
            format!("{plan}\n│ Function: DUCKDB_SCAN │"),
        ] {
            assert!(
                matches!(redacted_for(&plan, sql), Err(ReadError::Internal(_))),
                "must fail closed: {plan}"
            );
        }
        let own = "SELECT * FROM traces WHERE name = 'https://h/x.parquet'";
        assert!(
            matches!(
                redacted_for("│ name='https://h/x.parquet' │", own),
                Err(ReadError::Internal(_))
            ),
            "`.parquet` is checked on the full text, literals included"
        );
    }

    const JSON_PLAN: &str = r#"[{"name": "FILTER", "children": [
        {"name": "READ_PARQUET", "children": [], "extra_info": {"Filters": "", "Estimated Cardinality": "13110"}}],
        "extra_info": {"Expressions": "(name = CAST('a \"b\" /api/v1/users/12345/orders' AS VARCHAR))",
                       "Projections": ["span_id", "name"]}}]"#;

    #[test]
    fn a_json_plan_renders_unescaped_and_without_cardinality() {
        let out = render_plan(JSON_PLAN).expect("render");
        assert_eq!(
            out,
            "FILTER\n  Expressions: (name = CAST('a \"b\" /api/v1/users/12345/orders' AS VARCHAR))\n  \
             Projections: span_id, name\n  READ_PARQUET"
        );
        let sql = r#"SELECT * FROM traces WHERE name = 'a "b" /api/v1/users/12345/orders'"#;
        assert_eq!(
            redacted_for(&out, sql).unwrap(),
            out.replace("READ_PARQUET", "SCAN traces")
        );
    }

    #[test]
    fn an_engine_path_in_a_json_plan_still_fails_closed() {
        let plan = JSON_PLAN.replace(r#""Filters": """#, r#""File": "/etc/other/x.bin""#);
        let out = render_plan(&plan).expect("render");
        let sql = "SELECT * FROM traces WHERE name = 'a /api/v1/users/12345/orders'";
        assert!(
            matches!(redacted_for(&out, sql), Err(ReadError::Internal(_))),
            "{out}"
        );
        for shape in [
            r#"{"name": "X"}"#,
            r#"[{"name": "X", "extra_info": {"Rows": 13110}}]"#,
            "not json",
        ] {
            assert!(
                matches!(render_plan(shape), Err(ReadError::Internal(_))),
                "{shape}"
            );
        }
    }
}
