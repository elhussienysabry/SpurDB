// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Runtime configuration from `SPURDB_*` variables; see `docs/configurations.md`.
//! A malformed value is an error, never a silent default.

use std::time::Duration;

pub const MULTIPART_PART_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct RateLimitConfig {
    pub per_second: f64,
    pub burst: f64,
}

pub const DEFAULT_REQUESTS_PER_CORE: f64 = 500.0;

impl Default for RateLimitConfig {
    fn default() -> Self {
        let per_second = DEFAULT_REQUESTS_PER_CORE
            * crate::common::compute_resources::available_cores().get() as f64;
        Self {
            per_second,
            burst: 2.0 * per_second,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{var}: expected {expected}, got {got:?}")]
    Invalid {
        var: &'static str,
        expected: &'static str,
        got: String,
    },
    #[error("{var} is required but not set")]
    Missing { var: &'static str },
    #[error("{var}: {message}")]
    OutOfRange { var: &'static str, message: String },
}

#[derive(Debug, Clone)]
pub struct Config {
    pub server: ServerConfig,
    pub batch: BatchTuning,
    pub sink: SinkConfig,
    pub limits: LimitConfig,
    pub rate_limit: RateTuning,
    pub telemetry: TelemetryConfig,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// `SPURDB_WRITER_HOST`
    pub addr: String,
    /// `SPURDB_GRPC_ADDR`: `off` disables the OTLP/gRPC listener.
    pub grpc_addr: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct BatchTuning {
    /// `SPURDB_WRITER_NUM_THREADS`
    pub writer_threads: usize,
    /// `SPURDB_WRITER_BATCH_TIMEOUT_MS`
    pub max_delay: Duration,
    /// `SPURDB_BATCH_MAX_BYTES`
    pub max_bytes: usize,
    /// `SPURDB_MAX_BUFFERED_BYTES`
    pub max_buffered_bytes: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct SinkConfig {
    /// `SPURDB_WRITER_MAX_IN_FLIGHT_FILE_UPLOADS`
    pub max_in_flight_file_uploads: usize,
    pub schema_version: crate::common::schema::SchemaVersion,
    /// Where the trace table lives and in which format.
    pub table: TableLocation,
    /// `SPURDB_TRACE_TABLE_COMPRESSION`
    pub compression: Compression,
    /// `SPURDB_TRACE_ID_BLOOM_FILTER`. Off by default: the filter adds bytes and encode time.
    pub trace_id_bloom_filter: bool,
    pub iceberg: Option<IcebergConfig>,
    /// `SPURDB_MULTIPART_THRESHOLD_BYTES`. Multipart loses `PutMode::Create`.
    pub multipart_threshold_bytes: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct IcebergConfig {
    pub schema_version: crate::common::schema::SchemaVersion,
    pub namespace: String,
    pub table: String,
    /// `SPURDB_ICEBERG_CATALOG`
    pub catalog: CatalogKind,
    /// `SPURDB_ICEBERG_CATALOG_URI`
    pub catalog_uri: Option<String>,
    /// The storage path as a URL; tables live under it (see [`TableLocation`]).
    pub warehouse: String,
    /// `SPURDB_ICEBERG_COMMIT_INTERVAL_MS`. Zero is valid, so it bypasses `parse`.
    pub commit_interval: std::time::Duration,
    /// `SPURDB_ICEBERG_EXPIRE_INTERVAL_MS`
    pub expire_interval: Option<std::time::Duration>,
    /// `SPURDB_ICEBERG_EXPIRE_OLDER_THAN_MS`
    pub expire_older_than: std::time::Duration,
    /// `SPURDB_ICEBERG_RECOVERY_INTERVAL_MS`; `None` (0) disables recovery.
    pub recovery_interval: Option<std::time::Duration>,
    /// `SPURDB_ICEBERG_RECOVERY_MIN_AGE_MS`: younger markers may belong to a live commit.
    pub recovery_min_age: std::time::Duration,
    /// `SPURDB_ICEBERG_CATALOG_TIMEOUT_MS`: bound on each catalog call.
    pub catalog_timeout: std::time::Duration,
    /// `SPURDB_ICEBERG_COMMIT_TIMEOUT_MS`: bound on each snapshot commit attempt.
    pub commit_timeout: std::time::Duration,
    /// `SPURDB_S3_PATH_STYLE_ACCESS`: path-style URLs for S3-compatible endpoints.
    pub s3_path_style_access: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogKind {
    /// In-process and not durable: a restart loses every committed file's pointer.
    Memory,
    Rest,
    Glue,
    Sql,
}

impl CatalogKind {
    pub fn as_str(self) -> &'static str {
        match self {
            CatalogKind::Memory => "memory",
            CatalogKind::Rest => "rest",
            CatalogKind::Glue => "glue",
            CatalogKind::Sql => "sql",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    Zstd(Option<i32>),
    Lz4,
    None,
}

impl Compression {
    pub fn parquet(self) -> parquet::basic::Compression {
        use parquet::basic::{Compression as P, ZstdLevel};
        match self {
            Compression::Zstd(None) => P::ZSTD(ZstdLevel::default()),
            Compression::Zstd(Some(l)) => P::ZSTD(ZstdLevel::try_new(l).unwrap_or_default()),
            Compression::Lz4 => P::LZ4_RAW,
            Compression::None => P::UNCOMPRESSED,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LimitConfig {
    /// `SPURDB_MAX_BODY_BYTES`
    pub max_body_bytes: Option<usize>,
    /// `SPURDB_MAX_IN_FLIGHT_BYTES`: bounds the sum of admitted request bytes.
    pub max_in_flight_bytes: Option<usize>,
}

#[derive(Debug, Clone, Copy)]
pub struct RateTuning {
    /// `SPURDB_RATE_LIMIT_PER_SECOND`
    pub per_second: f64,
    /// `SPURDB_RATE_LIMIT_BURST`
    pub burst: f64,
}

#[derive(Debug, Clone)]
pub struct TelemetryConfig {
    /// `SPURDB_EXPORT_TRACES_OTLP_ENDPOINT`
    pub otlp_endpoint: Option<String>,
}

impl Config {
    /// The Iceberg block alone.
    #[cfg(any(test, feature = "test-util"))]
    pub fn iceberg_from_env(storage_path: &str) -> Result<Option<IcebergConfig>, ConfigError> {
        iceberg_config(&TableLocation::from_env(storage_path)?)
    }

    /// `storage_path` is `spurdb start-server --storage-path`; everything else is environment.
    pub fn from_env(storage_path: &str) -> Result<Self, ConfigError> {
        let table = TableLocation::from_env(storage_path)?;
        Ok(Self {
            server: ServerConfig {
                addr: string("SPURDB_WRITER_HOST", "0.0.0.0:4318"),
                grpc_addr: grpc_addr(),
            },
            batch: BatchTuning {
                writer_threads: writer_thread_count()?,
                max_delay: Duration::from_millis(parse("SPURDB_WRITER_BATCH_TIMEOUT_MS", 250)?),
                max_bytes: parse("SPURDB_BATCH_MAX_BYTES", 128 * 1024 * 1024)?,
                max_buffered_bytes: buffered_ceiling()?,
            },
            sink: SinkConfig {
                max_in_flight_file_uploads: parse(
                    "SPURDB_WRITER_MAX_IN_FLIGHT_FILE_UPLOADS",
                    crate::common::compute_resources::default_max_in_flight_file_uploads(),
                )?,
                schema_version: schema_version()?,
                compression: compression("SPURDB_TRACE_TABLE_COMPRESSION")?,
                trace_id_bloom_filter: on_off("SPURDB_TRACE_ID_BLOOM_FILTER", false)?,
                iceberg: iceberg_config(&table)?,
                table,
                multipart_threshold_bytes: multipart_threshold()?,
            },
            limits: LimitConfig {
                max_body_bytes: max_body_bytes()?,
                max_in_flight_bytes: in_flight_bytes()?,
            },
            rate_limit: rate_limit()?,
            telemetry: TelemetryConfig {
                otlp_endpoint: std::env::var("SPURDB_EXPORT_TRACES_OTLP_ENDPOINT")
                    .ok()
                    .filter(|s| !s.is_empty()),
            },
        })
    }

    /// One-line startup summary.
    pub fn summary(&self) -> String {
        format!(
            "addr={} grpc={} out={} batch={}ms/{}B compression={:?} bloom={} \
             max_body={} rate_limit={}/s burst {} otlp={} multipart={}",
            self.server.addr,
            self.server.grpc_addr.as_deref().unwrap_or("off"),
            self.sink.table.url(),
            self.batch.max_delay.as_millis(),
            self.batch.max_bytes,
            self.sink.compression,
            if self.sink.trace_id_bloom_filter {
                "on"
            } else {
                "off"
            },
            match self.limits.max_body_bytes {
                Some(b) => format!("{b}B"),
                None => "off".into(),
            },
            self.rate_limit.per_second,
            self.rate_limit.burst,
            self.telemetry.otlp_endpoint.as_deref().unwrap_or("off"),
            match self.sink.multipart_threshold_bytes {
                Some(b) => format!(">={b}B"),
                None => "off".into(),
            },
        )
    }
}

#[derive(Debug, Clone)]
pub struct ReadConfig {
    pub schema_version: crate::common::schema::SchemaVersion,
    /// `SPURDB_QUERY_HOST`
    pub addr: String,
    pub source: ReadSource,
    /// `SPURDB_QUERY_TIMEOUT_MS`
    pub query_timeout: Duration,
    /// `SPURDB_QUERY_MAX_ROWS`
    pub max_rows: u64,
    /// `SPURDB_MAX_CONCURRENT_QUERIES`
    pub max_concurrent: usize,
    /// `SPURDB_QUERY_METRICS_HOST`
    pub metrics_addr: String,
}

/// What the read path queries.
// ponytail: built once at startup; boxing buys nothing.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum ReadSource {
    Iceberg(IcebergConfig),
    Parquet { location: String },
}

pub const DEFAULT_READ_MAX_CONCURRENT: usize = 128;

pub fn read_config_from_env(storage_path: &str) -> Result<ReadConfig, ConfigError> {
    let addr = string("SPURDB_QUERY_HOST", "0.0.0.0:8815");
    let table = TableLocation::from_env(storage_path)?;
    let source = match iceberg_config(&table)? {
        // `memory` is the write server's own heap, invisible to a second process.
        Some(ice) if ice.catalog == CatalogKind::Memory => {
            return Err(ConfigError::Invalid {
                var: "SPURDB_ICEBERG_CATALOG",
                expected: "rest, glue or sql",
                got: "memory".to_string(),
            });
        }
        Some(ice) => ReadSource::Iceberg(ice),
        None => parquet_source(&table)?,
    };
    Ok(ReadConfig {
        schema_version: schema_version()?,
        addr,
        source,
        query_timeout: Duration::from_millis(parse("SPURDB_QUERY_TIMEOUT_MS", 60_000)?),
        max_rows: parse("SPURDB_QUERY_MAX_ROWS", 1_000_000)?,
        max_concurrent: parse("SPURDB_MAX_CONCURRENT_QUERIES", DEFAULT_READ_MAX_CONCURRENT)?,
        metrics_addr: string("SPURDB_QUERY_METRICS_HOST", "0.0.0.0:9464"),
    })
}

fn parquet_source(table: &TableLocation) -> Result<ReadSource, ConfigError> {
    if !matches!(table.scheme(), "file" | "s3" | "gs") {
        return Err(ConfigError::Invalid {
            var: STORAGE_PATH,
            expected:
                "s3://<bucket>/<prefix>, gs://<bucket>/<prefix> or a local path when SPURDB_TABLE_FORMAT=parquet is queried",
            got: table.storage_path.clone(),
        });
    }
    Ok(ReadSource::Parquet {
        location: table.local_path().unwrap_or_else(|| table.path()),
    })
}

fn writer_thread_count() -> Result<usize, ConfigError> {
    let count = parse(
        "SPURDB_WRITER_NUM_THREADS",
        crate::common::compute_resources::available_cores().get(),
    )?;
    if count == 0 {
        return Err(ConfigError::OutOfRange {
            var: "SPURDB_WRITER_NUM_THREADS",
            message: "must be a positive integer".into(),
        });
    }
    Ok(count)
}

fn schema_version() -> Result<crate::common::schema::SchemaVersion, ConfigError> {
    const VAR: &str = "SPURDB_TRACE_TABLE_SCHEMA_VERSION";
    let value = string(VAR, "V1");
    value.trim().parse().map_err(|_| ConfigError::Invalid {
        var: VAR,
        expected: "V1",
        got: value,
    })
}

/// The `spurdb start-server` flag, named in errors.
pub const STORAGE_PATH: &str = "--storage-path";

/// Kinds of table SpurDB stores. Each kind has its own directory under the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableType {
    TracesTable,
}

impl TableType {
    /// The directory under the database that holds tables of this type.
    pub fn dir(self) -> &'static str {
        match self {
            Self::TracesTable => "traces",
        }
    }

    pub fn default_table_name(self) -> &'static str {
        match self {
            Self::TracesTable => "traces_table",
        }
    }

    /// The setting that renames the table.
    pub fn table_name_var(self) -> &'static str {
        match self {
            Self::TracesTable => "SPURDB_TRACE_TABLE_NAME",
        }
    }
}

/// `SPURDB_TABLE_FORMAT`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFormat {
    Iceberg,
    Parquet,
}

pub const DEFAULT_DATABASE: &str = "default_db";

/// A table at `<storage_path>/<database>/<table type>/<table>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLocation {
    /// A URL without a trailing slash or query; a local path becomes an absolute `file://` URL.
    pub storage_path: String,
    /// The `?key=value` options of an object-store path, such as `region`.
    pub options: Option<String>,
    /// `SPURDB_DATABASE_NAME`
    pub database: String,
    pub table_type: TableType,
    /// `SPURDB_TRACE_TABLE_NAME`
    pub table: String,
    pub format: TableFormat,
}

impl TableLocation {
    pub fn from_env(storage_path: &str) -> Result<Self, ConfigError> {
        let table_type = TableType::TracesTable;
        let (storage_path, options) = storage_url(storage_path)?;
        Ok(Self {
            storage_path,
            options,
            database: name("SPURDB_DATABASE_NAME", DEFAULT_DATABASE)?,
            table_type,
            table: name(table_type.table_name_var(), table_type.default_table_name())?,
            format: table_format()?,
        })
    }

    pub fn scheme(&self) -> &str {
        self.storage_path
            .split_once("://")
            .map_or("file", |(s, _)| s)
    }

    /// `<storage_path>/<database>/<table type>`, the parent of the table directory.
    pub fn type_dir(&self) -> String {
        format!(
            "{}/{}/{}",
            self.storage_path,
            self.database,
            self.table_type.dir()
        )
    }

    /// The table directory as a URL, without object-store options.
    pub fn path(&self) -> String {
        format!("{}/{}", self.type_dir(), self.table)
    }

    /// [`Self::path`] with the object-store options appended.
    pub fn url(&self) -> String {
        with_options(self.path(), &self.options)
    }

    /// The table directory on the local filesystem; `None` for object stores.
    pub fn local_path(&self) -> Option<String> {
        local_path(&self.path())
    }
}

fn with_options(url: String, options: &Option<String>) -> String {
    match options {
        Some(o) => format!("{url}?{o}"),
        None => url,
    }
}

fn storage_url(raw: &str) -> Result<(String, Option<String>), ConfigError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(ConfigError::Missing { var: STORAGE_PATH });
    }
    let Some((scheme, _)) = raw.split_once("://") else {
        return Ok((
            file_url(raw.as_ref())?.trim_end_matches('/').to_string(),
            None,
        ));
    };
    const SUPPORTED: [&str; 7] = ["file", "s3", "s3a", "gs", "az", "azure", "abfss"];
    if !SUPPORTED.contains(&scheme) {
        return Err(ConfigError::OutOfRange {
            var: STORAGE_PATH,
            message: format!(
                "unsupported scheme `{scheme}`; expected one of {} or a local path",
                SUPPORTED.join(", ")
            ),
        });
    }
    let (path, options) = match raw.split_once('?') {
        Some((p, o)) if !o.is_empty() => (p, Some(o.to_string())),
        Some((p, _)) => (p, None),
        None => (raw, None),
    };
    Ok((path.trim_end_matches('/').to_string(), options))
}

/// A database or table name: also a directory and an Iceberg identifier, so letters, digits and `_` only.
fn name(var: &'static str, default: &str) -> Result<String, ConfigError> {
    let value = string(var, default);
    let value = value.trim();
    let valid = !value.is_empty()
        && value.len() <= 128
        && value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !valid {
        return Err(ConfigError::Invalid {
            var,
            expected: "1 to 128 letters, digits or underscores",
            got: value.to_string(),
        });
    }
    Ok(value.to_string())
}

fn table_format() -> Result<TableFormat, ConfigError> {
    const VAR: &str = "SPURDB_TABLE_FORMAT";
    match string(VAR, "iceberg").trim() {
        "iceberg" => Ok(TableFormat::Iceberg),
        "parquet" => Ok(TableFormat::Parquet),
        other => Err(ConfigError::Invalid {
            var: VAR,
            expected: "iceberg or parquet",
            got: other.to_string(),
        }),
    }
}

/// Whether a path names an object store rather than a local directory.
pub fn is_object_url(out: &str) -> bool {
    out.contains("://") && !out.starts_with("file://")
}

fn iceberg_config(location: &TableLocation) -> Result<Option<IcebergConfig>, ConfigError> {
    if location.format != TableFormat::Iceberg {
        return Ok(None);
    }
    let (namespace, table) = (location.database.as_str(), location.table.as_str());
    let warehouse = location.storage_path.clone();
    let local = local_path(&warehouse);

    let catalog = match std::env::var("SPURDB_ICEBERG_CATALOG")
        .ok()
        .as_deref()
        .map(str::trim)
    {
        None | Some("") => CatalogKind::Sql,
        Some("memory") => CatalogKind::Memory,
        Some("rest") => CatalogKind::Rest,
        Some("glue") => CatalogKind::Glue,
        Some("sql") => CatalogKind::Sql,
        Some(other) => {
            return Err(ConfigError::Invalid {
                var: "SPURDB_ICEBERG_CATALOG",
                expected: "memory, rest, glue or sql",
                got: other.to_string(),
            });
        }
    };

    let catalog_uri = std::env::var("SPURDB_ICEBERG_CATALOG_URI")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let catalog_uri = match (catalog_uri, catalog) {
        (None, CatalogKind::Sql) => {
            let path = match &local {
                Some(dir) => std::path::Path::new(dir).join("catalog.db"),
                None => std::path::PathBuf::from("spurdb-catalog.db"),
            };
            let url = file_url(&path)?;
            Some(format!("sqlite://{}?mode=rwc", &url["file://".len()..]))
        }
        (uri, _) => uri,
    };
    if catalog == CatalogKind::Rest && catalog_uri.is_none() {
        return Err(ConfigError::Missing {
            var: "SPURDB_ICEBERG_CATALOG_URI",
        });
    }

    // Not `parse`: zero is valid here.
    const INTERVAL: &str = "SPURDB_ICEBERG_COMMIT_INTERVAL_MS";
    let commit_interval = match std::env::var(INTERVAL).ok().as_deref().map(str::trim) {
        None | Some("") => std::time::Duration::from_millis(2_000),
        Some(raw) => {
            let ms: u64 = raw.parse().map_err(|_| ConfigError::Invalid {
                var: INTERVAL,
                expected: "milliseconds, 0 to snapshot every flush",
                got: raw.to_string(),
            })?;
            std::time::Duration::from_millis(ms)
        }
    };

    Ok(Some(IcebergConfig {
        schema_version: schema_version()?,
        namespace: namespace.to_string(),
        table: table.to_string(),
        catalog,
        catalog_uri,
        warehouse,
        commit_interval,
        expire_interval: expire_interval()?,
        expire_older_than: expire_older_than()?,
        recovery_interval: recovery_interval()?,
        recovery_min_age: recovery_min_age(commit_interval)?,
        catalog_timeout: std::time::Duration::from_millis(parse(
            "SPURDB_ICEBERG_CATALOG_TIMEOUT_MS",
            15_000u64,
        )?),
        commit_timeout: std::time::Duration::from_millis(parse(
            "SPURDB_ICEBERG_COMMIT_TIMEOUT_MS",
            30_000u64,
        )?),
        s3_path_style_access: on_off("SPURDB_S3_PATH_STYLE_ACCESS", false)?,
    }))
}

/// `file://` URL of `path`, resolved against the current directory.
fn file_url(path: &std::path::Path) -> Result<String, ConfigError> {
    let cwd = std::env::current_dir().map_err(|e| ConfigError::OutOfRange {
        var: STORAGE_PATH,
        message: format!("the current directory is unreadable: {e}"),
    })?;
    Ok(format!("file://{}", cwd.join(path).display()))
}

/// The filesystem path of a `file://` URL; `None` for object stores.
pub fn local_path(warehouse: &str) -> Option<String> {
    warehouse.strip_prefix("file://").map(str::to_string)
}

impl IcebergConfig {
    /// Where a new table's data and metadata go: `<storage path>/<database>/traces/<table>`.
    /// `None` without a storage path, which leaves the location to the catalog.
    pub fn table_location(&self) -> Option<String> {
        let root = self.warehouse.trim_end_matches('/');
        (!root.is_empty()).then(|| {
            format!(
                "{root}/{}/{}/{}",
                self.namespace,
                TableType::TracesTable.dir(),
                self.table
            )
        })
    }

    /// For the startup log: a remote catalog URI may carry credentials, so only sqlite is shown.
    pub fn describe(&self) -> String {
        let uri = match &self.catalog_uri {
            Some(u) if u.starts_with("sqlite:") => u.as_str(),
            Some(_) => "(remote)",
            None => "(none)",
        };
        format!(
            "catalog={} uri={} warehouse={}",
            self.catalog.as_str(),
            uri,
            self.warehouse
        )
    }
}

fn expire_interval() -> Result<Option<std::time::Duration>, ConfigError> {
    const VAR: &str = "SPURDB_ICEBERG_EXPIRE_INTERVAL_MS";
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(Some(std::time::Duration::from_secs(15 * 60))),
        Some("off") => Ok(None),
        Some(v) => match v.parse::<u64>() {
            Ok(0) => Err(ConfigError::OutOfRange {
                var: VAR,
                message: "must be > 0, or `off` to disable".to_string(),
            }),
            Ok(ms) => Ok(Some(std::time::Duration::from_millis(ms))),
            Err(_) => Err(ConfigError::Invalid {
                var: VAR,
                expected: "milliseconds > 0, or `off`",
                got: v.to_string(),
            }),
        },
    }
}

fn recovery_interval() -> Result<Option<std::time::Duration>, ConfigError> {
    const VAR: &str = "SPURDB_ICEBERG_RECOVERY_INTERVAL_MS";
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(Some(std::time::Duration::from_millis(60_000))),
        Some(v) => match v.parse::<u64>() {
            Ok(0) => Ok(None),
            Ok(ms) => Ok(Some(std::time::Duration::from_millis(ms))),
            Err(_) => Err(ConfigError::Invalid {
                var: VAR,
                expected: "milliseconds, 0 to disable",
                got: v.to_string(),
            }),
        },
    }
}

/// Well past a live writer's marker lifetime.
pub fn default_recovery_min_age(commit_interval: std::time::Duration) -> std::time::Duration {
    std::time::Duration::from_secs(60).max(commit_interval.saturating_mul(3))
}

fn recovery_min_age(
    commit_interval: std::time::Duration,
) -> Result<std::time::Duration, ConfigError> {
    const VAR: &str = "SPURDB_ICEBERG_RECOVERY_MIN_AGE_MS";
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(default_recovery_min_age(commit_interval)),
        Some(v) => v
            .parse::<u64>()
            .map(std::time::Duration::from_millis)
            .map_err(|_| ConfigError::Invalid {
                var: VAR,
                expected: "milliseconds",
                got: v.to_string(),
            }),
    }
}

fn expire_older_than() -> Result<std::time::Duration, ConfigError> {
    const VAR: &str = "SPURDB_ICEBERG_EXPIRE_OLDER_THAN_MS";
    const DEFAULT_MS: u64 = 24 * 60 * 60 * 1_000;
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(std::time::Duration::from_millis(DEFAULT_MS)),
        Some(v) => match v.parse::<u64>() {
            Ok(0) => Err(ConfigError::OutOfRange {
                var: VAR,
                message: "must be > 0; it is the time-travel horizon".to_string(),
            }),
            Ok(ms) => Ok(std::time::Duration::from_millis(ms)),
            Err(_) => Err(ConfigError::Invalid {
                var: VAR,
                expected: "milliseconds > 0",
                got: v.to_string(),
            }),
        },
    }
}

/// Caps inflated bytes, so a small gzip cannot expand to gigabytes.
fn max_body_bytes() -> Result<Option<usize>, ConfigError> {
    const VAR: &str = "SPURDB_MAX_BODY_BYTES";
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(Some(DEFAULT_MAX_BODY_BYTES)),
        Some("off") => Ok(None),
        Some(_) => parse(VAR, usize::MAX).map(Some),
    }
}

pub const DEFAULT_MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

fn in_flight_bytes() -> Result<Option<usize>, ConfigError> {
    const VAR: &str = "SPURDB_MAX_IN_FLIGHT_BYTES";
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(Some(crate::common::compute_resources::default_byte_budget())),
        Some("off") => Ok(None),
        Some(v) => match v.parse::<usize>() {
            Ok(0) => Err(ConfigError::OutOfRange {
                var: VAR,
                message: "must be greater than zero, or `off` to disable".into(),
            }),
            Ok(n) => Ok(Some(n)),
            Err(_) => Err(ConfigError::Invalid {
                var: VAR,
                expected: "a byte count, or `off`",
                got: v.to_string(),
            }),
        },
    }
}

fn multipart_threshold() -> Result<Option<usize>, ConfigError> {
    const VAR: &str = "SPURDB_MULTIPART_THRESHOLD_BYTES";
    const MIN_PART: usize = MULTIPART_PART_BYTES;
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") | Some("off") => Ok(None),
        Some(v) => match v.parse::<usize>() {
            Ok(n) if n < MIN_PART => Err(ConfigError::OutOfRange {
                var: VAR,
                message: format!(
                    "must be at least {MIN_PART} (the multipart part size), or `off` to disable"
                ),
            }),
            Ok(n) => Ok(Some(n)),
            Err(_) => Err(ConfigError::Invalid {
                var: VAR,
                expected: "a byte count >= the multipart part size, or `off`",
                got: v.to_string(),
            }),
        },
    }
}

fn buffered_ceiling() -> Result<Option<usize>, ConfigError> {
    const VAR: &str = "SPURDB_MAX_BUFFERED_BYTES";
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(Some(crate::common::compute_resources::default_byte_budget())),
        Some("off") => Ok(None),
        Some(v) => match v.parse::<usize>() {
            Ok(0) => Err(ConfigError::OutOfRange {
                var: VAR,
                message: "must be greater than zero, or `off` to disable".into(),
            }),
            Ok(n) => Ok(Some(n)),
            Err(_) => Err(ConfigError::Invalid {
                var: VAR,
                expected: "a byte count, or `off`",
                got: v.to_string(),
            }),
        },
    }
}

/// opendal's IRSA provider reads only `AWS_REGION`; copy it from `AWS_DEFAULT_REGION`.
pub fn ensure_aws_region() -> Option<String> {
    let present = |v: &str| std::env::var(v).ok().filter(|s| !s.trim().is_empty());
    if present("AWS_REGION").is_some() {
        return None;
    }
    let region = present("AWS_DEFAULT_REGION")?;
    std::env::set_var("AWS_REGION", &region);
    Some(region)
}

/// Unset or empty is `default`; anything unrecognised is an error.
pub fn on_off(var: &'static str, default: bool) -> Result<bool, ConfigError> {
    let raw = std::env::var(var).unwrap_or_default();
    parse_bool(raw.trim(), default).ok_or_else(|| ConfigError::Invalid {
        var,
        expected: "on/off, true/false, 1/0 or yes/no",
        got: raw.trim().to_string(),
    })
}

fn parse_bool(v: &str, default: bool) -> Option<bool> {
    match v.to_ascii_lowercase().as_str() {
        "" => Some(default),
        "on" | "true" | "1" | "yes" => Some(true),
        "off" | "false" | "0" | "no" => Some(false),
        _ => None,
    }
}

pub(crate) fn string(var: &'static str, default: &str) -> String {
    std::env::var(var)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn grpc_addr() -> Option<String> {
    const VAR: &str = "SPURDB_GRPC_ADDR";
    match std::env::var(VAR).ok().as_deref().map(str::trim) {
        None | Some("") => Some("0.0.0.0:4317".to_string()),
        Some("off") => None,
        Some(addr) => Some(addr.to_string()),
    }
}

#[cfg(feature = "duckdb-engine")]
pub(crate) fn parse_or_zero(var: &'static str, default: u64) -> Result<u64, ConfigError> {
    let raw = string(var, &default.to_string());
    raw.trim().parse().map_err(|_| ConfigError::Invalid {
        var,
        expected: "a non-negative integer",
        got: raw,
    })
}

pub(crate) fn parse<T>(var: &'static str, default: T) -> Result<T, ConfigError>
where
    T: std::str::FromStr + PartialOrd + Default + Copy,
{
    let Ok(raw) = std::env::var(var) else {
        return Ok(default);
    };
    if raw.trim().is_empty() {
        return Ok(default);
    }
    let parsed: T = raw.trim().parse().map_err(|_| ConfigError::Invalid {
        var,
        expected: "a number",
        got: raw.clone(),
    })?;
    if parsed <= T::default() {
        return Err(ConfigError::OutOfRange {
            var,
            message: format!("must be greater than zero, got {raw}"),
        });
    }
    Ok(parsed)
}

fn compression(var: &'static str) -> Result<Compression, ConfigError> {
    match std::env::var(var).as_deref().map(str::trim) {
        Err(_) | Ok("") | Ok("zstd") => Ok(Compression::Zstd(None)),
        Ok("none") | Ok("uncompressed") => Ok(Compression::None),
        Ok("lz4") => Ok(Compression::Lz4),
        Ok(v) if v.starts_with("zstd:") => {
            let n: i32 = v[5..].parse().map_err(|_| ConfigError::Invalid {
                var,
                expected: "zstd, zstd:<level>, lz4, or none",
                got: v.to_string(),
            })?;
            parquet::basic::ZstdLevel::try_new(n).map_err(|_| ConfigError::Invalid {
                var,
                expected: "a zstd level in 1..=22",
                got: n.to_string(),
            })?;
            Ok(Compression::Zstd(Some(n)))
        }
        Ok(other) => Err(ConfigError::Invalid {
            var,
            expected: "zstd, zstd:<level>, lz4, or none",
            got: other.to_string(),
        }),
    }
}

fn rate_limit() -> Result<RateTuning, ConfigError> {
    let per_core = finite_rate("SPURDB_RATE_LIMIT_PER_CORE", DEFAULT_REQUESTS_PER_CORE)?;
    let per_second = finite_rate(
        "SPURDB_RATE_LIMIT_PER_SECOND",
        per_core * crate::common::compute_resources::available_cores().get() as f64,
    )?;
    let burst = finite_rate("SPURDB_RATE_LIMIT_BURST", 2.0 * per_second)?;
    Ok(RateTuning { per_second, burst })
}

fn finite_rate(var: &'static str, default: f64) -> Result<f64, ConfigError> {
    let value = parse(var, default)?;
    if !value.is_finite() || value <= 0.0 {
        return Err(ConfigError::OutOfRange {
            var,
            message: "must be a finite positive number".into(),
        });
    }
    Ok(value)
}

#[cfg(test)]
mod tests {

    #[test]
    fn zstd_level_is_parsed_and_range_checked() {
        for (v, want) in [
            ("zstd", Compression::Zstd(None)),
            ("zstd:1", Compression::Zstd(Some(1))),
            ("zstd:22", Compression::Zstd(Some(22))),
            ("lz4", Compression::Lz4),
            ("none", Compression::None),
        ] {
            with_env(&[("SPURDB_TRACE_TABLE_COMPRESSION", v)], || {
                assert_eq!(
                    compression("SPURDB_TRACE_TABLE_COMPRESSION").unwrap(),
                    want,
                    "{v}"
                );
            });
        }
        for bad in ["zstd:0", "zstd:23", "zstd:x", "zstd:-1"] {
            with_env(&[("SPURDB_TRACE_TABLE_COMPRESSION", bad)], || {
                assert!(
                    compression("SPURDB_TRACE_TABLE_COMPRESSION").is_err(),
                    "{bad} should be rejected"
                );
            });
        }
    }

    #[test]
    fn file_uploads_default_to_ten_per_effective_core() {
        with_env(&[], || {
            assert_eq!(
                Config::from_env(&storage())
                    .unwrap()
                    .sink
                    .max_in_flight_file_uploads,
                10 * crate::common::compute_resources::available_cores().get(),
                "default must scale with effective cores"
            );
        });
        with_env(&[("SPURDB_WRITER_MAX_IN_FLIGHT_FILE_UPLOADS", "1")], || {
            assert_eq!(
                Config::from_env(&storage())
                    .unwrap()
                    .sink
                    .max_in_flight_file_uploads,
                1,
                "a single active upload must remain configurable"
            );
        });
    }

    #[test]
    fn upload_limit_rejects_zero_negative_fractional_and_malformed_counts() {
        for value in ["0", "-1", "1.5", "invalid"] {
            with_env(
                &[("SPURDB_WRITER_MAX_IN_FLIGHT_FILE_UPLOADS", value)],
                || assert!(Config::from_env(&storage()).is_err()),
            );
        }
    }

    #[test]
    fn parse_bool_accepts_the_shared_words_only() {
        for v in ["on", "ON", "true", "True", "1", "yes", "YES"] {
            assert_eq!(parse_bool(v, false), Some(true), "{v:?}");
        }
        for v in ["off", "Off", "false", "FALSE", "0", "no", "No"] {
            assert_eq!(parse_bool(v, true), Some(false), "{v:?}");
        }
        assert_eq!(parse_bool("", true), Some(true));
        assert_eq!(parse_bool("", false), Some(false));
        for v in ["y", "n", "2", "enable", "onn"] {
            assert_eq!(parse_bool(v, false), None, "{v:?}");
        }
    }

    use super::*;
    use std::sync::Mutex;

    /// Env vars are process-global, so config tests serialise on this.
    /// Stands in for `--storage-path`; unset, it is the relative `test-storage`.
    fn storage() -> String {
        std::env::var("TEST_STORAGE_PATH")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "test-storage".into())
    }

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn with_env<T>(vars: &[(&str, &str)], f: impl FnOnce() -> T) -> T {
        let _guard = ENV_LOCK.lock().unwrap();
        const ALL: &[&str] = &[
            "SPURDB_WRITER_HOST",
            "SPURDB_GRPC_ADDR",
            "SPURDB_WRITER_NUM_THREADS",
            "SPURDB_TRACE_TABLE_SCHEMA_VERSION",
            "SPURDB_TABLE_FORMAT",
            "SPURDB_DATABASE_NAME",
            "SPURDB_TRACE_TABLE_NAME",
            "TEST_STORAGE_PATH",
            "SPURDB_ICEBERG_CATALOG",
            "SPURDB_ICEBERG_CATALOG_URI",
            "SPURDB_ICEBERG_COMMIT_INTERVAL_MS",
            "SPURDB_ICEBERG_EXPIRE_INTERVAL_MS",
            "SPURDB_ICEBERG_RECOVERY_INTERVAL_MS",
            "SPURDB_ICEBERG_RECOVERY_MIN_AGE_MS",
            "SPURDB_ICEBERG_CATALOG_TIMEOUT_MS",
            "SPURDB_ICEBERG_COMMIT_TIMEOUT_MS",
            "SPURDB_WRITER_BATCH_TIMEOUT_MS",
            "SPURDB_BATCH_MAX_BYTES",
            "SPURDB_TRACE_TABLE_COMPRESSION",
            "SPURDB_TRACE_ID_BLOOM_FILTER",
            "SPURDB_MAX_BODY_BYTES",
            "SPURDB_MAX_IN_FLIGHT_BYTES",
            "SPURDB_MAX_BUFFERED_BYTES",
            "SPURDB_RATE_LIMIT_PER_SECOND",
            "SPURDB_RATE_LIMIT_PER_CORE",
            "SPURDB_RATE_LIMIT_BURST",
            "SPURDB_EXPORT_TRACES_OTLP_ENDPOINT",
            "SPURDB_WRITER_MAX_IN_FLIGHT_FILE_UPLOADS",
            "SPURDB_EXPORT_TRACES_SAMPLE_RATIO",
            "SPURDB_MULTIPART_THRESHOLD_BYTES",
            "SPURDB_S3_PATH_STYLE_ACCESS",
        ];
        let saved: Vec<(&str, Option<String>)> =
            ALL.iter().map(|v| (*v, std::env::var(v).ok())).collect();
        for v in ALL {
            std::env::remove_var(v);
        }
        for (k, v) in vars {
            std::env::set_var(k, v);
        }
        let out = f();
        for (v, prev) in saved {
            match prev {
                Some(p) => std::env::set_var(v, p),
                None => std::env::remove_var(v),
            }
        }
        out
    }

    #[test]
    fn worker_count_defaults_to_cores_and_accepts_positive_overrides() {
        with_env(&[], || {
            assert_eq!(
                Config::from_env(&storage()).unwrap().batch.writer_threads,
                crate::common::compute_resources::available_cores().get()
            )
        });
        with_env(&[("SPURDB_WRITER_NUM_THREADS", "3")], || {
            assert_eq!(
                Config::from_env(&storage()).unwrap().batch.writer_threads,
                3
            )
        });
        for value in ["0", "-1", "1.5", "invalid"] {
            with_env(&[("SPURDB_WRITER_NUM_THREADS", value)], || {
                assert!(Config::from_env(&storage()).is_err())
            });
        }
    }

    #[test]
    fn schema_version_defaults_to_v1_for_writers_and_queries() {
        use crate::common::schema::SchemaVersion;
        let writer = with_env(&[], || Config::from_env(&storage())).unwrap();
        assert_eq!(writer.sink.schema_version, SchemaVersion::V1);
        assert_eq!(read_env(&[]).unwrap().schema_version, SchemaVersion::V1);
        let writer = with_env(&[("SPURDB_TRACE_TABLE_SCHEMA_VERSION", "V1")], || {
            Config::from_env(&storage())
        })
        .unwrap();
        assert_eq!(writer.sink.schema_version, SchemaVersion::V1);
        assert_eq!(
            read_env(&[("SPURDB_TRACE_TABLE_SCHEMA_VERSION", "V1")])
                .unwrap()
                .schema_version,
            SchemaVersion::V1
        );
        for value in ["V2", "v1", "1", "unknown"] {
            let vars = [("SPURDB_TRACE_TABLE_SCHEMA_VERSION", value)];
            assert!(matches!(
                with_env(&vars, || Config::from_env(&storage())),
                Err(ConfigError::Invalid {
                    var: "SPURDB_TRACE_TABLE_SCHEMA_VERSION",
                    ..
                })
            ));
            assert!(matches!(
                read_env(&vars),
                Err(ConfigError::Invalid {
                    var: "SPURDB_TRACE_TABLE_SCHEMA_VERSION",
                    ..
                })
            ));
        }
    }

    #[test]
    fn multipart_threshold_comes_from_the_environment() {
        for (set, want) in [
            (None, None),
            (Some("off"), None),
            (Some(""), None),
            (Some("8388608"), Some(8 * 1024 * 1024)),
            (Some("67108864"), Some(64 * 1024 * 1024)),
        ] {
            let vars: Vec<(&str, &str)> = match set {
                Some(v) => vec![("SPURDB_MULTIPART_THRESHOLD_BYTES", v)],
                None => vec![],
            };
            let got = with_env(&vars, || {
                Config::from_env(&storage()).map(|c| c.sink.multipart_threshold_bytes)
            });
            assert_eq!(
                got.unwrap(),
                want,
                "SPURDB_MULTIPART_THRESHOLD_BYTES={set:?}"
            );
        }
    }

    #[test]
    fn a_threshold_under_the_s3_part_floor_is_refused() {
        for bad in ["0", "1024", "5242879", "banana"] {
            let got = with_env(&[("SPURDB_MULTIPART_THRESHOLD_BYTES", bad)], || {
                Config::from_env(&storage())
            });
            assert!(got.is_err(), "{bad} must be refused, not accepted");
        }
    }

    #[test]
    fn max_body_bytes_parses_off_empty_and_rejects_garbage() {
        for (v, want) in [
            ("off", None),
            ("", Some(DEFAULT_MAX_BODY_BYTES)),
            (" 4096 ", Some(4096)),
        ] {
            let c = with_env(&[("SPURDB_MAX_BODY_BYTES", v)], || {
                Config::from_env(&storage())
            })
            .unwrap();
            assert_eq!(c.limits.max_body_bytes, want, "{v:?}");
            assert!(c.summary().contains(&format!(
                "max_body={}",
                want.map_or("off".into(), |b| format!("{b}B"))
            )));
        }
        for bad in ["16MiB", "-1", "0", "abc"] {
            let got = with_env(&[("SPURDB_MAX_BODY_BYTES", bad)], || {
                Config::from_env(&storage())
            });
            assert!(got.is_err(), "{bad} must be refused");
        }
    }

    #[test]
    fn defaults_match_the_documented_values() {
        with_env(&[], || {
            let c = Config::from_env(&storage()).expect("defaults should be valid");
            assert_eq!(c.server.addr, "0.0.0.0:4318");
            assert_eq!(c.server.grpc_addr.as_deref(), Some("0.0.0.0:4317"));
            assert_eq!(c.batch.max_delay, Duration::from_millis(250));
            assert_eq!(c.batch.max_bytes, 128 * 1024 * 1024);
            assert_eq!(
                c.batch.max_buffered_bytes,
                Some(crate::common::compute_resources::default_byte_budget())
            );
            assert_eq!(c.limits.max_in_flight_bytes, c.batch.max_buffered_bytes);
            assert_eq!(c.sink.compression, Compression::Zstd(None));
            assert_eq!(c.limits.max_body_bytes, Some(16 * 1024 * 1024));
            let r = c.rate_limit;
            let default = RateLimitConfig::default();
            assert_eq!(r.per_second, default.per_second);
            assert_eq!(r.burst, default.burst);
            assert_eq!(c.telemetry.otlp_endpoint, None);
        });
    }

    #[test]
    fn grpc_address_defaults_on_and_accepts_an_override_or_off() {
        for (value, want) in [
            (None, Some("0.0.0.0:4317")),
            (Some(""), Some("0.0.0.0:4317")),
            (Some(" 127.0.0.1:14317 "), Some("127.0.0.1:14317")),
            (Some("off"), None),
        ] {
            let mut vars = vec![];
            if let Some(value) = value {
                vars.push(("SPURDB_GRPC_ADDR", value));
            }
            let got = with_env(&vars, || {
                Config::from_env(&storage()).unwrap().server.grpc_addr
            });
            assert_eq!(got.as_deref(), want, "{value:?}");
        }
    }

    #[test]
    fn every_tunable_can_be_overridden() {
        with_env(
            &[
                ("SPURDB_WRITER_HOST", "127.0.0.1:9999"),
                ("SPURDB_TABLE_FORMAT", "parquet"),
                ("TEST_STORAGE_PATH", "/tmp/x"),
                ("SPURDB_WRITER_BATCH_TIMEOUT_MS", "500"),
                ("SPURDB_BATCH_MAX_BYTES", "1048576"),
                ("SPURDB_TRACE_TABLE_COMPRESSION", "none"),
                ("SPURDB_MAX_BODY_BYTES", "2048"),
                ("SPURDB_RATE_LIMIT_PER_SECOND", "7"),
                ("SPURDB_RATE_LIMIT_BURST", "9"),
                (
                    "SPURDB_EXPORT_TRACES_OTLP_ENDPOINT",
                    "http://collector:4318",
                ),
            ],
            || {
                let c = Config::from_env(&storage()).unwrap();
                assert_eq!(c.server.addr, "127.0.0.1:9999");
                assert_eq!(
                    c.sink.table.url(),
                    "file:///tmp/x/default_db/traces/traces_table"
                );
                assert_eq!(c.batch.max_delay, Duration::from_millis(500));
                assert_eq!(c.batch.max_bytes, 1048576);
                assert_eq!(c.sink.compression, Compression::None);
                assert_eq!(c.limits.max_body_bytes, Some(2048));
                let r = c.rate_limit;
                assert_eq!(r.per_second, 7.0);
                assert_eq!(r.burst, 9.0);
                assert_eq!(
                    c.telemetry.otlp_endpoint.as_deref(),
                    Some("http://collector:4318")
                );
            },
        );
    }

    #[test]
    fn memory_budgets_keep_explicit_overrides_and_disable() {
        for (value, expected) in [("123456", Some(123456)), ("off", None)] {
            with_env(
                &[
                    ("SPURDB_MAX_IN_FLIGHT_BYTES", value),
                    ("SPURDB_MAX_BUFFERED_BYTES", value),
                ],
                || {
                    let c = Config::from_env(&storage()).unwrap();
                    assert_eq!(c.limits.max_in_flight_bytes, expected);
                    assert_eq!(c.batch.max_buffered_bytes, expected);
                },
            );
        }
        with_env(&[("SPURDB_BATCH_MAX_BYTES", "1048576")], || {
            let c = Config::from_env(&storage()).unwrap();
            assert_eq!(
                c.batch.max_buffered_bytes,
                Some(crate::common::compute_resources::default_byte_budget())
            );
        });
        for var in ["SPURDB_MAX_IN_FLIGHT_BYTES", "SPURDB_MAX_BUFFERED_BYTES"] {
            for bad in ["0", "5%", "NaN"] {
                with_env(&[(var, bad)], || {
                    assert!(Config::from_env(&storage()).is_err())
                });
            }
        }
    }

    #[test]
    fn rate_defaults_scale_with_cores_and_overrides() {
        with_env(&[("SPURDB_RATE_LIMIT_PER_CORE", "100")], || {
            let rate = Config::from_env(&storage()).unwrap().rate_limit;
            assert_eq!(
                rate.per_second,
                100.0 * crate::common::compute_resources::available_cores().get() as f64
            );
            assert_eq!(rate.burst, 2.0 * rate.per_second);
        });
        with_env(
            &[
                ("SPURDB_RATE_LIMIT_PER_CORE", "100"),
                ("SPURDB_RATE_LIMIT_PER_SECOND", "75"),
            ],
            || {
                let rate = Config::from_env(&storage()).unwrap().rate_limit;
                assert_eq!(rate.per_second, 75.0);
                assert_eq!(rate.burst, 150.0);
            },
        );
        for var in [
            "SPURDB_RATE_LIMIT_PER_CORE",
            "SPURDB_RATE_LIMIT_PER_SECOND",
            "SPURDB_RATE_LIMIT_BURST",
        ] {
            for bad in ["0", "-1", "NaN", "inf", "1e309"] {
                with_env(&[(var, bad)], || {
                    assert!(Config::from_env(&storage()).is_err())
                });
            }
        }
    }

    #[test]
    fn a_malformed_value_is_an_error() {
        for (var, value) in [
            ("SPURDB_WRITER_BATCH_TIMEOUT_MS", "5ms"),
            ("SPURDB_BATCH_MAX_BYTES", "5MB"),
            ("SPURDB_MAX_BODY_BYTES", "lots"),
        ] {
            with_env(&[(var, value)], || {
                let err = match Config::from_env(&storage()) {
                    Err(e) => e,
                    Ok(_) => panic!("{var}={value} should be rejected"),
                };
                assert!(
                    matches!(err, ConfigError::Invalid { .. }),
                    "{var}: got {err}"
                );
            });
        }
    }

    #[test]
    fn zero_is_rejected() {
        for var in ["SPURDB_WRITER_BATCH_TIMEOUT_MS", "SPURDB_BATCH_MAX_BYTES"] {
            with_env(&[(var, "0")], || {
                assert!(
                    matches!(
                        Config::from_env(&storage()),
                        Err(ConfigError::OutOfRange { .. })
                    ),
                    "{var}=0 should be rejected"
                );
            });
        }
    }

    #[test]
    fn every_variant_maps_to_its_parquet_codec() {
        use parquet::basic::{Compression as P, ZstdLevel};
        assert_eq!(Compression::Lz4.parquet(), P::LZ4_RAW);
        assert_eq!(Compression::None.parquet(), P::UNCOMPRESSED);
        assert_eq!(
            Compression::Zstd(Some(5)).parquet(),
            P::ZSTD(ZstdLevel::try_new(5).unwrap())
        );
        assert_eq!(
            Compression::Zstd(None).parquet(),
            P::ZSTD(ZstdLevel::default())
        );
    }

    #[test]
    fn aws_region_falls_back_to_the_default_region() {
        temp_env::with_vars(
            [
                ("AWS_REGION", None),
                ("AWS_DEFAULT_REGION", Some("eu-west-1")),
            ],
            || {
                assert_eq!(ensure_aws_region().as_deref(), Some("eu-west-1"));
                assert_eq!(std::env::var("AWS_REGION").as_deref(), Ok("eu-west-1"));
            },
        );
        temp_env::with_vars(
            [
                ("AWS_REGION", Some("us-west-2")),
                ("AWS_DEFAULT_REGION", Some("eu-west-1")),
            ],
            || {
                assert_eq!(ensure_aws_region(), None);
                assert_eq!(std::env::var("AWS_REGION").as_deref(), Ok("us-west-2"));
            },
        );
    }

    #[test]
    fn compression_accepts_only_known_values() {
        for (v, expected) in [
            ("zstd", Compression::Zstd(None)),
            ("lz4", Compression::Lz4),
            ("none", Compression::None),
        ] {
            with_env(&[("SPURDB_TRACE_TABLE_COMPRESSION", v)], || {
                assert_eq!(
                    Config::from_env(&storage()).unwrap().sink.compression,
                    expected
                );
            });
        }
        with_env(&[("SPURDB_TRACE_TABLE_COMPRESSION", "gzip")], || {
            assert!(matches!(
                Config::from_env(&storage()),
                Err(ConfigError::Invalid { .. })
            ));
        });
    }

    #[test]
    fn trace_id_bloom_filter_is_opt_in() {
        with_env(&[], || {
            let c = Config::from_env(&storage()).unwrap();
            assert!(!c.sink.trace_id_bloom_filter);
            assert!(c.summary().contains("bloom=off"));
        });
        for v in ["on", "true", "1", "yes"] {
            with_env(&[("SPURDB_TRACE_ID_BLOOM_FILTER", v)], || {
                let c = Config::from_env(&storage()).unwrap();
                assert!(c.sink.trace_id_bloom_filter, "{v:?}");
                assert!(c.summary().contains("bloom=on"));
            });
        }
        with_env(&[("SPURDB_TRACE_ID_BLOOM_FILTER", "maybe")], || {
            assert!(matches!(
                Config::from_env(&storage()),
                Err(ConfigError::Invalid { .. })
            ));
        });
    }

    #[test]
    fn no_credentials_are_needed_to_start() {
        with_env(&[], || {
            assert!(Config::from_env(&storage()).is_ok());
            assert!(read_config_from_env(&storage()).is_ok());
        });
    }

    #[test]
    fn a_local_path_is_not_an_object_url() {
        assert!(is_object_url("s3://bucket/prefix"));
        assert!(is_object_url("gs://bucket/prefix"));
        assert!(!is_object_url("./spurdb-data"));
        assert!(!is_object_url("file:///data/spurdb"));
    }

    #[test]
    fn an_iceberg_url_parses_into_a_catalog_config() {
        with_env(
            &[
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
                ("SPURDB_ICEBERG_CATALOG", "rest"),
                ("SPURDB_ICEBERG_CATALOG_URI", "https://catalog:8181"),
                ("TEST_STORAGE_PATH", "s3://bucket/warehouse"),
            ],
            || {
                let ice = Config::from_env(&storage())
                    .expect("config")
                    .sink
                    .iceberg
                    .expect("the iceberg format must produce a block");
                assert_eq!(ice.namespace, "spurdb");
                assert_eq!(ice.table, "traces");
                assert_eq!(ice.catalog, CatalogKind::Rest);
                assert_eq!(ice.warehouse, "s3://bucket/warehouse");
                assert_eq!(
                    ice.commit_interval,
                    std::time::Duration::from_millis(2_000),
                    "default commit interval must be two seconds"
                );
                assert_eq!(
                    ice.recovery_interval,
                    Some(std::time::Duration::from_secs(60))
                );
                assert_eq!(ice.recovery_min_age, std::time::Duration::from_secs(60));
            },
        );
    }

    #[test]
    fn snapshot_expiry_defaults_to_fifteen_minutes() {
        for value in [None, Some(""), Some("  ")] {
            let mut vars = vec![
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
            ];
            if let Some(value) = value {
                vars.push(("SPURDB_ICEBERG_EXPIRE_INTERVAL_MS", value));
            }
            let interval = with_env(&vars, || {
                Config::from_env(&storage())
                    .unwrap()
                    .sink
                    .iceberg
                    .unwrap()
                    .expire_interval
            });
            assert_eq!(interval, Some(std::time::Duration::from_secs(15 * 60)));
        }
    }

    #[test]
    fn snapshot_expiry_interval_accepts_overrides_and_off() {
        for (value, expected) in [
            ("off", None),
            (" off ", None),
            ("300000", Some(std::time::Duration::from_secs(5 * 60))),
            ("900000", Some(std::time::Duration::from_secs(15 * 60))),
        ] {
            with_env(
                &[
                    ("SPURDB_DATABASE_NAME", "spurdb"),
                    ("SPURDB_TRACE_TABLE_NAME", "traces"),
                    ("SPURDB_ICEBERG_EXPIRE_INTERVAL_MS", value),
                ],
                || {
                    let interval = Config::from_env(&storage())
                        .unwrap()
                        .sink
                        .iceberg
                        .unwrap()
                        .expire_interval;
                    assert_eq!(interval, expected, "{value}");
                },
            );
        }
    }

    #[test]
    fn snapshot_expiry_interval_rejects_invalid_values() {
        for value in ["0", "-1", "soon"] {
            with_env(
                &[
                    ("SPURDB_DATABASE_NAME", "spurdb"),
                    ("SPURDB_TRACE_TABLE_NAME", "traces"),
                    ("SPURDB_ICEBERG_EXPIRE_INTERVAL_MS", value),
                ],
                || assert!(Config::from_env(&storage()).is_err(), "{value}"),
            );
        }
    }

    #[test]
    fn recovery_vars_parse() {
        let base = [
            ("SPURDB_DATABASE_NAME", "spurdb"),
            ("SPURDB_TRACE_TABLE_NAME", "traces"),
        ];
        let ice = |extra: &[(&str, &str)]| {
            let vars: Vec<_> = base.iter().chain(extra).copied().collect();
            with_env(&vars, || {
                Config::from_env(&storage()).map(|c| c.sink.iceberg.unwrap())
            })
        };
        let disabled = ice(&[("SPURDB_ICEBERG_RECOVERY_INTERVAL_MS", "0")]).unwrap();
        assert_eq!(disabled.recovery_interval, None, "0 disables");
        let every = ice(&[("SPURDB_ICEBERG_RECOVERY_INTERVAL_MS", "5000")]).unwrap();
        assert_eq!(
            every.recovery_interval,
            Some(std::time::Duration::from_secs(5))
        );
        assert!(ice(&[("SPURDB_ICEBERG_RECOVERY_INTERVAL_MS", "soon")]).is_err());

        let slow = ice(&[("SPURDB_ICEBERG_COMMIT_INTERVAL_MS", "40000")]).unwrap();
        assert_eq!(
            slow.recovery_min_age,
            std::time::Duration::from_secs(120),
            "3x a long commit interval"
        );
        let set = ice(&[("SPURDB_ICEBERG_RECOVERY_MIN_AGE_MS", "90000")]).unwrap();
        assert_eq!(set.recovery_min_age, std::time::Duration::from_secs(90));
        assert!(ice(&[("SPURDB_ICEBERG_RECOVERY_MIN_AGE_MS", "-1")]).is_err());
    }

    #[test]
    fn s3_path_style_access_defaults_off_and_is_a_validated_on_off() {
        with_env(&[], || {
            let ice = Config::from_env(&storage()).unwrap().sink.iceberg.unwrap();
            assert!(!ice.s3_path_style_access);
        });
        let on = read_env(&[
            ("SPURDB_ICEBERG_CATALOG", "sql"),
            ("SPURDB_S3_PATH_STYLE_ACCESS", "on"),
        ])
        .unwrap();
        let ReadSource::Iceberg(ice) = on.source else {
            panic!("want Iceberg")
        };
        assert!(ice.s3_path_style_access);
        let err = with_env(&[("SPURDB_S3_PATH_STYLE_ACCESS", "sometimes")], || {
            Config::from_env(&storage()).unwrap_err()
        });
        assert!(
            err.to_string().contains("SPURDB_S3_PATH_STYLE_ACCESS"),
            "{err}"
        );
        let err = read_env(&[("SPURDB_S3_PATH_STYLE_ACCESS", "sometimes")]).unwrap_err();
        assert!(
            err.to_string().contains("SPURDB_S3_PATH_STYLE_ACCESS"),
            "{err}"
        );
    }

    #[test]
    fn a_non_iceberg_out_yields_no_iceberg_block() {
        with_env(
            &[
                ("SPURDB_TABLE_FORMAT", "parquet"),
                ("TEST_STORAGE_PATH", "s3://bucket/prefix"),
            ],
            || {
                assert!(Config::from_env(&storage()).unwrap().sink.iceberg.is_none());
            },
        );
    }

    #[test]
    fn a_table_lives_under_storage_path_database_type_and_table() {
        with_env(&[("TEST_STORAGE_PATH", "s3://bucket/root/")], || {
            let t = TableLocation::from_env(&storage()).unwrap();
            assert_eq!(
                (
                    t.database.as_str(),
                    t.table.as_str(),
                    t.table_type,
                    t.format
                ),
                (
                    "default_db",
                    "traces_table",
                    TableType::TracesTable,
                    TableFormat::Iceberg
                )
            );
            assert_eq!(t.type_dir(), "s3://bucket/root/default_db/traces");
            assert_eq!(t.url(), "s3://bucket/root/default_db/traces/traces_table");
            assert_eq!((t.scheme(), t.local_path()), ("s3", None));
            let ice = Config::from_env(&storage()).unwrap().sink.iceberg.unwrap();
            assert_eq!(
                (
                    ice.warehouse.as_str(),
                    ice.namespace.as_str(),
                    ice.table.as_str()
                ),
                ("s3://bucket/root", "default_db", "traces_table")
            );
            assert_eq!(
                ice.table_location().as_deref(),
                Some("s3://bucket/root/default_db/traces/traces_table")
            );
        });
    }

    #[test]
    fn the_database_and_table_can_be_renamed() {
        with_env(
            &[
                ("TEST_STORAGE_PATH", "gs://b/p"),
                ("SPURDB_DATABASE_NAME", "prod"),
                ("SPURDB_TRACE_TABLE_NAME", "agent_traces"),
            ],
            || {
                let cfg = Config::from_env(&storage()).unwrap();
                assert_eq!(cfg.sink.table.url(), "gs://b/p/prod/traces/agent_traces");
                let ice = cfg.sink.iceberg.unwrap();
                assert_eq!(
                    (ice.namespace.as_str(), ice.table.as_str()),
                    ("prod", "agent_traces")
                );
            },
        );
    }

    #[test]
    fn an_invalid_database_or_table_name_is_rejected() {
        for var in ["SPURDB_DATABASE_NAME", "SPURDB_TRACE_TABLE_NAME"] {
            for bad in ["a/b", "a.b", "has space", "..", "dash-ed"] {
                let err = with_env(&[(var, bad)], || Config::from_env(&storage())).expect_err(bad);
                assert!(err.to_string().contains(var), "{bad:?}: {err}");
            }
        }
    }

    #[test]
    fn the_storage_path_accepts_local_paths_and_object_urls_and_keeps_options() {
        let at = |raw: &str| with_env(&[], || TableLocation::from_env(raw));
        let local = at("/data/spurdb/").unwrap();
        assert_eq!(local.storage_path, "file:///data/spurdb");
        assert_eq!(
            local.local_path().as_deref(),
            Some("/data/spurdb/default_db/traces/traces_table")
        );
        assert_eq!(at("file:///data/spurdb").unwrap(), local);
        let cwd = std::env::current_dir().unwrap();
        assert_eq!(
            at("rel/dir").unwrap().storage_path,
            format!("file://{}", cwd.join("rel/dir").display())
        );
        let s3 = at("s3://b/p/?region=us-west-2").unwrap();
        assert_eq!(s3.path(), "s3://b/p/default_db/traces/traces_table");
        assert_eq!(
            s3.url(),
            "s3://b/p/default_db/traces/traces_table?region=us-west-2"
        );
        for scheme in ["s3a", "gs", "az", "azure", "abfss"] {
            assert!(at(&format!("{scheme}://b/p")).is_ok(), "{scheme}");
        }
        for bad in [
            "",
            "  ",
            "iceberg://ns/table",
            "http://host/x",
            "ftp://host/x",
        ] {
            let err = at(bad).expect_err(bad);
            assert!(err.to_string().contains("--storage-path"), "{bad:?}: {err}");
        }
    }

    #[test]
    fn the_table_format_is_iceberg_unless_parquet_is_chosen() {
        let format = |v: &str| {
            with_env(&[("SPURDB_TABLE_FORMAT", v)], || {
                Config::from_env(&storage())
            })
        };
        assert!(format("iceberg").unwrap().sink.iceberg.is_some());
        let parquet = format("parquet").unwrap();
        assert!(parquet.sink.iceberg.is_none());
        assert_eq!(parquet.sink.table.format, TableFormat::Parquet);
        for bad in ["Iceberg", "delta", "hudi"] {
            let err = format(bad).expect_err(bad);
            assert!(err.to_string().contains("SPURDB_TABLE_FORMAT"), "{err}");
        }
    }

    #[test]
    fn rest_without_a_uri_is_rejected() {
        with_env(
            &[
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
                ("SPURDB_ICEBERG_CATALOG", "rest"),
                ("TEST_STORAGE_PATH", "s3://bucket/warehouse"),
            ],
            || {
                let err = Config::from_env(&storage()).expect_err("rest needs a uri");
                assert!(
                    err.to_string().contains("SPURDB_ICEBERG_CATALOG_URI"),
                    "the error should name the missing variable, got: {err}"
                );
            },
        );
    }

    #[test]
    fn sql_catalog_defaults_its_uri_and_accepts_an_override() {
        let vars = [
            ("SPURDB_DATABASE_NAME", "spurdb"),
            ("SPURDB_TRACE_TABLE_NAME", "traces"),
            ("SPURDB_ICEBERG_CATALOG", "sql"),
            ("TEST_STORAGE_PATH", "file:///tmp/wh"),
        ];
        with_env(&vars, || {
            let ice = Config::from_env(&storage())
                .expect("local sql")
                .sink
                .iceberg
                .unwrap();
            assert_eq!(
                ice.catalog_uri.as_deref(),
                Some("sqlite:///tmp/wh/catalog.db?mode=rwc")
            );
        });
        let remote = ("TEST_STORAGE_PATH", "s3://b/w");
        with_env(&[vars[0], vars[1], remote], || {
            let ice = Config::from_env(&storage())
                .expect("remote sql")
                .sink
                .iceberg
                .unwrap();
            assert_eq!(
                ice.catalog_uri,
                Some(format!(
                    "sqlite://{}/spurdb-catalog.db?mode=rwc",
                    std::env::current_dir().unwrap().display()
                ))
            );
        });
        let uri = (
            "SPURDB_ICEBERG_CATALOG_URI",
            "sqlite:///tmp/wh/catalog.db?mode=rwc",
        );
        with_env(&[vars[0], vars[1], remote, uri], || {
            let ice = Config::from_env(&storage())
                .expect("sql config")
                .sink
                .iceberg
                .unwrap();
            assert_eq!(ice.catalog, CatalogKind::Sql);
            assert_eq!(ice.catalog_uri.as_deref(), Some(uri.1));
        });
    }

    #[test]
    fn read_config_accepts_sql_and_refuses_memory() {
        let out = ("SPURDB_TABLE_FORMAT", "iceberg");
        let cfg = read_env(&[out, ("SPURDB_ICEBERG_CATALOG", "sql")]).expect("sql");
        assert!(matches!(cfg.source, ReadSource::Iceberg(ref i) if i.catalog == CatalogKind::Sql));
        let err = read_env(&[out, ("SPURDB_ICEBERG_CATALOG", "memory")]).expect_err("memory");
        assert!(err.to_string().contains("rest, glue or sql"), "{err}");
    }

    #[test]
    fn glue_needs_no_uri() {
        with_env(
            &[
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
                ("SPURDB_ICEBERG_CATALOG", "glue"),
                ("TEST_STORAGE_PATH", "s3://bucket/warehouse"),
            ],
            || {
                let ice = Config::from_env(&storage())
                    .expect("glue config")
                    .sink
                    .iceberg
                    .unwrap();
                assert_eq!(ice.catalog, CatalogKind::Glue);
                assert!(ice.catalog_uri.is_none());
            },
        );
    }

    #[test]
    fn local_defaults_are_a_cwd_warehouse_and_a_sqlite_catalog_in_it() {
        let wh = format!(
            "file://{}",
            std::env::current_dir()
                .unwrap()
                .join("test-storage")
                .display()
        );
        let uri = format!("sqlite://{}/catalog.db?mode=rwc", &wh["file://".len()..]);
        let out = ("SPURDB_TABLE_FORMAT", "iceberg");
        let ice = with_env(&[out], || Config::from_env(&storage()).expect("defaults"))
            .sink
            .iceberg
            .unwrap();
        assert_eq!(
            (
                ice.catalog,
                ice.catalog_uri.as_deref(),
                ice.warehouse.as_str()
            ),
            (CatalogKind::Sql, Some(uri.as_str()), wh.as_str())
        );
        // The reader must land on the same catalog, or it reads nothing.
        let read = read_env(&[
            out,
            ("TEST_STORAGE_PATH", ""),
            ("SPURDB_ICEBERG_CATALOG_URI", ""),
        ])
        .expect("reader defaults");
        let ReadSource::Iceberg(r) = read.source else {
            panic!("want Iceberg")
        };
        assert_eq!(
            (r.catalog, r.catalog_uri, r.warehouse),
            (ice.catalog, ice.catalog_uri, ice.warehouse)
        );
    }

    #[test]
    fn with_no_settings_the_iceberg_table_is_default_db_traces_table_for_writer_and_reader() {
        let cfg = with_env(&[], || Config::from_env(&storage()).expect("no env"));
        assert_eq!(cfg.sink.table.format, TableFormat::Iceberg);
        assert!(cfg
            .sink
            .table
            .url()
            .ends_with("/test-storage/default_db/traces/traces_table"));
        let ice = cfg.sink.iceberg.expect("iceberg sink");
        assert_eq!(
            (ice.namespace.as_str(), ice.table.as_str()),
            ("default_db", "traces_table")
        );
        assert_eq!(ice.catalog, CatalogKind::Sql);
        let unset = [
            ("TEST_STORAGE_PATH", ""),
            ("SPURDB_ICEBERG_CATALOG_URI", ""),
        ];
        let ReadSource::Iceberg(r) = read_env(&unset).expect("reader").source else {
            panic!("want Iceberg")
        };
        assert_eq!(
            (r.namespace, r.table, r.catalog_uri),
            (ice.namespace, ice.table, ice.catalog_uri)
        );
    }

    #[test]
    fn a_plain_path_warehouse_is_local_and_becomes_a_file_url() {
        let vars = [
            ("SPURDB_DATABASE_NAME", "spurdb"),
            ("SPURDB_TRACE_TABLE_NAME", "traces"),
            ("TEST_STORAGE_PATH", "/data/wh/"),
        ];
        let ice = with_env(&vars, || Config::from_env(&storage()).expect("plain path"))
            .sink
            .iceberg
            .unwrap();
        assert_eq!(ice.catalog, CatalogKind::Sql);
        assert_eq!(ice.warehouse, "file:///data/wh");
        assert_eq!(
            ice.catalog_uri.as_deref(),
            Some("sqlite:///data/wh/catalog.db?mode=rwc")
        );
    }

    #[test]
    fn remote_warehouses_default_to_the_same_local_sqlite_catalog_for_writer_and_reader() {
        for wh in [
            "s3://b/w",
            "s3a://b/w",
            "gs://b/w",
            "az://c/w",
            "abfss://c@a/w",
        ] {
            let vars = [
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
                ("TEST_STORAGE_PATH", wh),
                ("SPURDB_ICEBERG_CATALOG_URI", ""),
            ];
            let ice = with_env(&vars, || Config::from_env(&storage()).expect(wh))
                .sink
                .iceberg
                .unwrap();
            assert_eq!(ice.catalog, CatalogKind::Sql);
            assert_eq!(ice.warehouse, wh);
            assert_eq!(
                ice.catalog_uri,
                Some(format!(
                    "sqlite://{}/spurdb-catalog.db?mode=rwc",
                    std::env::current_dir().unwrap().display()
                ))
            );
            let ReadSource::Iceberg(reader) = read_env(&vars).expect(wh).source else {
                panic!("want Iceberg")
            };
            assert_eq!(
                (reader.catalog, reader.catalog_uri, reader.warehouse),
                (ice.catalog, ice.catalog_uri, ice.warehouse)
            );
        }
    }

    #[test]
    fn an_explicit_memory_catalog_is_still_accepted_by_the_writer() {
        let vars = [
            ("SPURDB_DATABASE_NAME", "spurdb"),
            ("SPURDB_TRACE_TABLE_NAME", "traces"),
            ("SPURDB_ICEBERG_CATALOG", "memory"),
            ("TEST_STORAGE_PATH", "s3://b/w"),
        ];
        let ice = with_env(&vars, || Config::from_env(&storage()).expect("memory"))
            .sink
            .iceberg
            .unwrap();
        assert_eq!(ice.catalog, CatalogKind::Memory);
        assert!(ice.catalog_uri.is_none());
    }

    #[test]
    fn describe_hides_a_remote_catalog_uri() {
        let vars = [
            ("SPURDB_DATABASE_NAME", "spurdb"),
            ("SPURDB_TRACE_TABLE_NAME", "traces"),
            ("SPURDB_ICEBERG_CATALOG", "rest"),
            ("SPURDB_ICEBERG_CATALOG_URI", "https://user:pw@c:8181"),
            ("TEST_STORAGE_PATH", "s3://b/w"),
        ];
        let ice = with_env(&vars, || Config::from_env(&storage()).unwrap())
            .sink
            .iceberg
            .unwrap();
        assert_eq!(
            ice.describe(),
            "catalog=rest uri=(remote) warehouse=s3://b/w"
        );
    }

    #[test]
    fn a_zero_commit_interval_is_allowed() {
        with_env(
            &[
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
                ("SPURDB_ICEBERG_CATALOG", "rest"),
                ("SPURDB_ICEBERG_CATALOG_URI", "https://c:8181"),
                ("TEST_STORAGE_PATH", "s3://b/w"),
                ("SPURDB_ICEBERG_COMMIT_INTERVAL_MS", "0"),
            ],
            || {
                let ice = Config::from_env(&storage())
                    .expect("zero is valid")
                    .sink
                    .iceberg
                    .unwrap();
                assert_eq!(ice.commit_interval, std::time::Duration::ZERO);
            },
        );
    }

    #[test]
    fn a_malformed_commit_interval_is_rejected() {
        with_env(
            &[
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
                ("SPURDB_ICEBERG_CATALOG", "rest"),
                ("SPURDB_ICEBERG_CATALOG_URI", "https://c:8181"),
                ("TEST_STORAGE_PATH", "s3://b/w"),
                ("SPURDB_ICEBERG_COMMIT_INTERVAL_MS", "soon"),
            ],
            || assert!(Config::from_env(&storage()).is_err()),
        );
    }

    #[test]
    fn an_unknown_catalog_is_rejected() {
        with_env(
            &[
                ("SPURDB_DATABASE_NAME", "spurdb"),
                ("SPURDB_TRACE_TABLE_NAME", "traces"),
                ("SPURDB_ICEBERG_CATALOG", "hive"),
                ("TEST_STORAGE_PATH", "s3://b/w"),
            ],
            || {
                let err = Config::from_env(&storage()).expect_err("hive is not wired");
                assert!(
                    err.to_string().contains("glue or sql"),
                    "the error should name the options, got: {err}"
                );
            },
        );
    }

    fn read_env(vars: &[(&str, &str)]) -> Result<ReadConfig, ConfigError> {
        let _guard = ENV_LOCK.lock().unwrap();
        let mut all: Vec<(&str, Option<&str>)> = [
            "SPURDB_TRACE_TABLE_SCHEMA_VERSION",
            "SPURDB_TABLE_FORMAT",
            "SPURDB_DATABASE_NAME",
            "SPURDB_TRACE_TABLE_NAME",
            "TEST_STORAGE_PATH",
            "SPURDB_ICEBERG_CATALOG",
            "SPURDB_QUERY_HOST",
            "SPURDB_QUERY_TIMEOUT_MS",
            "SPURDB_QUERY_MAX_ROWS",
            "SPURDB_MAX_CONCURRENT_QUERIES",
            "SPURDB_QUERY_METRICS_HOST",
            "SPURDB_S3_PATH_STYLE_ACCESS",
        ]
        .into_iter()
        .map(|k| (k, None))
        .collect();
        all.extend([
            ("TEST_STORAGE_PATH", Some("s3://b/w")),
            ("SPURDB_ICEBERG_CATALOG_URI", Some("http://catalog:8181")),
        ]);
        for (k, v) in vars {
            all.retain(|(n, _)| n != k);
            all.push((k, Some(v)));
        }
        temp_env::with_vars(all, || read_config_from_env(&storage()))
    }

    fn parquet_location(cfg: ReadConfig) -> String {
        match cfg.source {
            ReadSource::Parquet { location } => location,
            ReadSource::Iceberg(_) => panic!("want Parquet"),
        }
    }

    #[test]
    fn read_config_limits_default_take_overrides_and_refuse_zero() {
        let d = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "/data"),
        ])
        .expect("defaults");
        assert_eq!(d.query_timeout, Duration::from_secs(60));
        assert_eq!((d.max_rows, d.max_concurrent), (1_000_000, 128));
        let o = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "/data"),
            ("SPURDB_QUERY_TIMEOUT_MS", "1500"),
            ("SPURDB_QUERY_MAX_ROWS", "10"),
            ("SPURDB_MAX_CONCURRENT_QUERIES", "2"),
        ])
        .expect("overrides");
        assert_eq!(o.query_timeout, Duration::from_millis(1500));
        assert_eq!((o.max_rows, o.max_concurrent), (10, 2));
        for var in [
            "SPURDB_QUERY_TIMEOUT_MS",
            "SPURDB_QUERY_MAX_ROWS",
            "SPURDB_MAX_CONCURRENT_QUERIES",
        ] {
            let err = read_env(&[
                ("SPURDB_TABLE_FORMAT", "parquet"),
                ("TEST_STORAGE_PATH", "/data"),
                (var, "0"),
            ])
            .expect_err(var);
            assert!(
                matches!(err, ConfigError::OutOfRange { .. }),
                "{var}: {err}"
            );
        }
    }

    #[test]
    fn read_config_metrics_addr_defaults_and_takes_an_override() {
        let d = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "/data"),
        ])
        .expect("defaults");
        assert_eq!(d.metrics_addr, "0.0.0.0:9464");
        let o = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "/data"),
            ("SPURDB_QUERY_METRICS_HOST", "127.0.0.1:0"),
        ])
        .expect("override");
        assert_eq!(o.metrics_addr, "127.0.0.1:0");
    }

    #[test]
    fn read_config_takes_iceberg_from_a_shared_catalog() {
        let cfg = read_env(&[
            ("SPURDB_DATABASE_NAME", "ns"),
            ("SPURDB_TRACE_TABLE_NAME", "t"),
            ("SPURDB_ICEBERG_CATALOG", "rest"),
        ])
        .expect("valid");
        assert_eq!(cfg.addr, "0.0.0.0:8815");
        let ReadSource::Iceberg(ice) = cfg.source else {
            panic!("want Iceberg")
        };
        assert_eq!(ice.table, "t");
        assert!(
            read_env(&[
                ("SPURDB_DATABASE_NAME", "ns"),
                ("SPURDB_TRACE_TABLE_NAME", "t"),
                ("SPURDB_ICEBERG_CATALOG", "memory"),
            ])
            .is_err(),
            "a memory catalog is another process's heap"
        );
    }

    #[test]
    fn read_config_takes_parquet_from_s3_or_a_local_dir() {
        let s3 = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "s3://b/p"),
        ])
        .expect("s3");
        assert_eq!(
            parquet_location(s3),
            "s3://b/p/default_db/traces/traces_table"
        );
        let opts = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "s3://b/p/?region=us-west-2"),
        ])
        .expect("s3");
        assert_eq!(
            parquet_location(opts),
            "s3://b/p/default_db/traces/traces_table"
        );
        let local = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "./dir"),
        ])
        .expect("local");
        let cwd = std::env::current_dir().unwrap();
        assert_eq!(
            parquet_location(local),
            format!(
                "{}/default_db/traces/traces_table",
                cwd.join("./dir").display()
            )
        );
    }

    #[test]
    fn read_config_accepts_gcs_for_the_parquet_format() {
        let gcs = read_env(&[
            ("SPURDB_TABLE_FORMAT", "parquet"),
            ("TEST_STORAGE_PATH", "gs://b/p"),
        ])
        .expect("gs");
        assert_eq!(
            parquet_location(gcs),
            "gs://b/p/default_db/traces/traces_table"
        );
    }

    #[test]
    fn read_config_refuses_other_object_stores() {
        for out in ["az://c/p", "s4://b/p"] {
            assert!(
                read_env(&[
                    ("SPURDB_TABLE_FORMAT", "parquet"),
                    ("TEST_STORAGE_PATH", out)
                ])
                .is_err(),
                "{out}"
            );
        }
    }
}
