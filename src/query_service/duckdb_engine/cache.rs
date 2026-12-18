// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use duckdb::Connection;

use super::{engine_err, quote};
use crate::query_service::ReadError;

const BLOCK_BYTES: usize = 1024 * 1024;
const DEFAULT_DIRECTORY: &str = "./spurdb-read-cache";
// cache_httpfs defaults to 250 entries each, fewer than one day partition's files.
const DEFAULT_CACHE_ENTRIES: usize = 1000;

fn directory(raw: &str) -> Result<String, ReadError> {
    let path = std::path::Path::new(raw);
    if path.parent().is_none()
        || path
            .components()
            .any(|p| matches!(p, std::path::Component::ParentDir))
    {
        return Err(ReadError::Rejected(
            "SPURDB_QUERY_CACHE_DIR must name a non-root local directory without '..'".into(),
        ));
    }
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path).map_err(engine_err)?;
    let path = std::fs::canonicalize(path).map_err(engine_err)?;
    if path.parent().is_none() {
        return Err(ReadError::Rejected(
            "the cache directory cannot be the filesystem root".into(),
        ));
    }
    for child in ["blocks", "spill"] {
        let child = path.join(child);
        std::fs::create_dir_all(&child).map_err(engine_err)?;
        if !std::fs::canonicalize(child)
            .map_err(engine_err)?
            .starts_with(&path)
        {
            return Err(ReadError::Rejected(
                "cache subdirectories must stay inside the cache directory".into(),
            ));
        }
    }
    path.into_os_string()
        .into_string()
        .map_err(|_| ReadError::Rejected("the cache directory must be UTF-8".into()))
}

fn settings(
    root: &str,
    memory: usize,
    duckdb_memory: usize,
    reserve: u64,
    max_file_handles: usize,
    max_metadata_files: usize,
) -> Result<String, ReadError> {
    if memory < BLOCK_BYTES || duckdb_memory < BLOCK_BYTES {
        return Err(ReadError::Rejected(
            "reader cache and DuckDB memory budgets must be at least 1 MiB".into(),
        ));
    }
    let root = quote(root);
    Ok(format!(
        "SET GLOBAL cache_httpfs_type = 'on_disk';
         SET GLOBAL cache_httpfs_profile_type = 'temp';
         SET GLOBAL cache_httpfs_cache_directory = '{root}/blocks';
         SET GLOBAL cache_httpfs_cache_block_size = {BLOCK_BYTES};
         SET GLOBAL cache_httpfs_disk_cache_reader_enable_memory_cache = true;
         SET GLOBAL cache_httpfs_disk_cache_reader_mem_cache_block_count = {};
         SET GLOBAL cache_httpfs_enable_metadata_cache = true;
         SET GLOBAL cache_httpfs_metadata_cache_entry_size = {max_metadata_files};
         SET GLOBAL cache_httpfs_enable_file_handle_cache = true;
         SET GLOBAL cache_httpfs_file_handle_cache_entry_size = {max_file_handles};
         SET GLOBAL cache_httpfs_enable_glob_cache = false;
         SET GLOBAL cache_httpfs_enable_cache_validation = true;
         SET GLOBAL cache_httpfs_min_disk_bytes_for_cache = {reserve};
         SET GLOBAL parquet_metadata_cache = true;
         SET GLOBAL memory_limit = '{duckdb_memory}B';
         SET GLOBAL temp_directory = '{root}/spill';",
        memory / BLOCK_BYTES,
    ))
}

pub(super) fn configure(conn: &Connection) -> Result<Option<String>, ReadError> {
    configure_with(conn, |conn| {
        conn.execute_batch("INSTALL cache_httpfs FROM community; LOAD cache_httpfs;")
            .map_err(engine_err)
    })
}

fn configure_with(
    conn: &Connection,
    load_cache_extension: impl FnOnce(&Connection) -> Result<(), ReadError>,
) -> Result<Option<String>, ReadError> {
    let default_memory = crate::common::compute_resources::default_byte_budget();
    let duckdb_memory = default_memory.saturating_mul(4);
    if duckdb_memory < BLOCK_BYTES {
        return Err(ReadError::Rejected(
            "automatic query buffer-manager budget must be at least 1 MiB".into(),
        ));
    }
    if !crate::common::config::on_off("SPURDB_QUERY_FILE_CACHING_ENABLED", true)
        .map_err(engine_err)?
    {
        return disable_file_cache(conn, duckdb_memory);
    }
    let root = directory(&crate::common::config::string(
        "SPURDB_QUERY_CACHE_DIR",
        DEFAULT_DIRECTORY,
    ))?;
    let memory = crate::common::config::parse("SPURDB_QUERY_CACHE_MEMORY_BYTES", default_memory)
        .map_err(engine_err)?;
    let reserve = crate::common::config::parse(
        "SPURDB_QUERY_CACHE_MIN_FREE_DISK_BYTES",
        1024_u64 * 1024 * 1024,
    )
    .map_err(engine_err)?;
    let max_file_handles = crate::common::config::parse(
        "SPURDB_QUERY_SERVICE_CACHE_MAX_FILE_HANDLES",
        DEFAULT_CACHE_ENTRIES,
    )
    .map_err(engine_err)?;
    let max_metadata_files = crate::common::config::parse(
        "SPURDB_QUERY_SERVICE_CACHE_MAX_METADATA_FILES",
        DEFAULT_CACHE_ENTRIES,
    )
    .map_err(engine_err)?;
    let sql = settings(
        &root,
        memory,
        duckdb_memory,
        reserve,
        max_file_handles,
        max_metadata_files,
    )?;
    if let Err(error) = load_cache_extension(conn) {
        tracing::warn!(%error, "reader file caching unavailable; continuing without cache_httpfs");
        return disable_file_cache(conn, duckdb_memory);
    }
    conn.execute_batch(&sql).map_err(engine_err)?;
    tracing::info!(cache_dir = %root, memory_bytes = memory, duckdb_memory_bytes = duckdb_memory, reserved_disk_bytes = reserve, max_file_handles, max_metadata_files, "reader memory and disk data caches configured");
    Ok(Some(root))
}

fn disable_file_cache(
    conn: &Connection,
    duckdb_memory: usize,
) -> Result<Option<String>, ReadError> {
    conn.execute_batch(&format!(
        "SET GLOBAL memory_limit = '{duckdb_memory}B'; SET GLOBAL parquet_metadata_cache = true;"
    ))
    .map_err(engine_err)?;
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir() -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        std::env::temp_dir().join(format!(
            "spurdb-reader-cache-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        ))
    }

    fn isolated_environment_test(name: &str, test: impl FnOnce()) {
        const MARKER: &str = "SPURDB_TEST_CACHE_CONFIG_CHILD";
        const COMPLETED: &str = "isolated cache configuration completed";
        if std::env::var(MARKER).as_deref() == Ok(name) {
            test();
            println!("{COMPLETED}");
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                &format!("query_service::duckdb_engine::cache::tests::{name}"),
                "--exact",
                "--nocapture",
            ])
            .env(MARKER, name)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains(COMPLETED),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn rejects_root_traversal_and_small_budgets() {
        assert!(directory("/").is_err());
        assert!(directory("/tmp/../cache").is_err());
        assert!(settings("/tmp/cache", BLOCK_BYTES - 1, BLOCK_BYTES, 1, 1, 1).is_err());
        assert!(settings("/tmp/cache", BLOCK_BYTES, BLOCK_BYTES - 1, 1, 1, 1).is_err());
    }

    #[test]
    fn defaults_enable_both_tiers_without_benchmark_environment() {
        temp_env::with_vars_unset(
            [
                "SPURDB_QUERY_FILE_CACHING_ENABLED",
                "SPURDB_QUERY_CACHE_DIR",
                "SPURDB_QUERY_CACHE_MEMORY_BYTES",
                "SPURDB_QUERY_CACHE_MIN_FREE_DISK_BYTES",
                "SPURDB_QUERY_SERVICE_CACHE_MAX_FILE_HANDLES",
                "SPURDB_QUERY_SERVICE_CACHE_MAX_METADATA_FILES",
            ],
            || {
                let conn = Connection::open_in_memory().unwrap();
                let root = configure(&conn).unwrap().expect("cache enabled by default");
                assert_eq!(
                    std::path::Path::new(&root),
                    std::fs::canonicalize(DEFAULT_DIRECTORY).unwrap()
                );
                let enabled: bool = conn.query_row("SELECT current_setting('cache_httpfs_disk_cache_reader_enable_memory_cache')", [], |r| r.get(0)).unwrap();
                assert!(enabled);
                let count: u64 = conn.query_row("SELECT current_setting('cache_httpfs_disk_cache_reader_mem_cache_block_count')", [], |r| r.get(0)).unwrap();
                assert_eq!(
                    count,
                    (crate::common::compute_resources::default_byte_budget() / BLOCK_BYTES) as u64
                );
                let kind: String = conn
                    .query_row("SELECT current_setting('cache_httpfs_type')", [], |r| {
                        r.get(0)
                    })
                    .unwrap();
                assert_eq!(kind, "on_disk");
                for setting in [
                    "cache_httpfs_file_handle_cache_entry_size",
                    "cache_httpfs_metadata_cache_entry_size",
                ] {
                    let entries: u64 = conn
                        .query_row(&format!("SELECT current_setting('{setting}')"), [], |r| {
                            r.get(0)
                        })
                        .unwrap();
                    assert_eq!(entries, DEFAULT_CACHE_ENTRIES as u64, "{setting}");
                }
            },
        );
    }

    #[test]
    fn query_cache_settings_apply_memory_blocks_and_disk_reserve() {
        isolated_environment_test(
            "query_cache_settings_apply_memory_blocks_and_disk_reserve",
            || {
                let root = tempdir();
                let path = root.to_str().unwrap();
                temp_env::with_vars(
                    [
                        ("SPURDB_QUERY_FILE_CACHING_ENABLED", Some("on")),
                        ("SPURDB_QUERY_CACHE_DIR", Some(path)),
                        ("SPURDB_QUERY_CACHE_MEMORY_BYTES", Some("2621440")),
                        ("SPURDB_QUERY_CACHE_MIN_FREE_DISK_BYTES", Some("1048576")),
                        ("SPURDB_QUERY_SERVICE_CACHE_MAX_FILE_HANDLES", Some("1500")),
                        (
                            "SPURDB_QUERY_SERVICE_CACHE_MAX_METADATA_FILES",
                            Some("1200"),
                        ),
                    ],
                    || {
                        let connection = Connection::open_in_memory().unwrap();
                        let configured = configure(&connection).unwrap().unwrap();
                        assert_eq!(
                            std::path::Path::new(&configured),
                            std::fs::canonicalize(&root).unwrap()
                        );
                        let blocks: u64 = connection.query_row("SELECT current_setting('cache_httpfs_disk_cache_reader_mem_cache_block_count')", [], |row| row.get(0)).unwrap();
                        let reserve: u64 = connection
                            .query_row(
                                "SELECT current_setting('cache_httpfs_min_disk_bytes_for_cache')",
                                [],
                                |row| row.get(0),
                            )
                            .unwrap();
                        assert_eq!(blocks, 2, "partial blocks must round down");
                        assert_eq!(reserve, 1_048_576);
                        let entries = |setting: &str| -> u64 {
                            connection
                                .query_row(
                                    &format!("SELECT current_setting('{setting}')"),
                                    [],
                                    |row| row.get(0),
                                )
                                .unwrap()
                        };
                        assert_eq!(entries("cache_httpfs_file_handle_cache_entry_size"), 1500);
                        assert_eq!(entries("cache_httpfs_metadata_cache_entry_size"), 1200);
                    },
                );
                std::fs::remove_dir_all(root).unwrap();
            },
        );
    }

    #[test]
    fn disabling_query_file_cache_keeps_metadata_cache_without_loading_the_extension() {
        isolated_environment_test(
            "disabling_query_file_cache_keeps_metadata_cache_without_loading_the_extension",
            || {
                temp_env::with_vars(
                    [
                        ("SPURDB_QUERY_FILE_CACHING_ENABLED", Some("off")),
                        ("SPURDB_QUERY_CACHE_DIR", Some("/")),
                        ("SPURDB_QUERY_CACHE_MEMORY_BYTES", Some("not-a-number")),
                    ],
                    || {
                        let connection = Connection::open_in_memory().unwrap();
                        assert_eq!(configure(&connection).unwrap(), None);
                        // Extension-file inspection races installs in the parent test process.
                        let loaded: bool = connection
                            .query_row(
                                "SELECT count(*) > 0 FROM duckdb_settings() WHERE name = 'cache_httpfs_type'",
                                [],
                                |row| row.get(0),
                            )
                            .unwrap();
                        let metadata: bool = connection
                            .query_row(
                                "SELECT current_setting('parquet_metadata_cache')",
                                [],
                                |row| row.get(0),
                            )
                            .unwrap();
                        assert!(!loaded);
                        assert!(metadata);
                    },
                );
            },
        );
    }

    #[test]
    fn a_missing_cache_extension_falls_back_to_no_file_cache() {
        isolated_environment_test(
            "a_missing_cache_extension_falls_back_to_no_file_cache",
            || {
                let root = tempdir();
                temp_env::with_vars(
                    [
                        ("SPURDB_QUERY_FILE_CACHING_ENABLED", Some("on")),
                        ("SPURDB_QUERY_CACHE_DIR", Some(root.to_str().unwrap())),
                    ],
                    || {
                        let conn = Connection::open_in_memory().unwrap();
                        let configured = configure_with(&conn, |_| {
                            Err(ReadError::Internal("extension unavailable".into()))
                        })
                        .unwrap();
                        assert_eq!(configured, None);
                        let loaded: bool = conn
                            .query_row(
                                "SELECT count(*) > 0 FROM duckdb_settings() WHERE name = 'cache_httpfs_type'",
                                [],
                                |row| row.get(0),
                            )
                            .unwrap();
                        let metadata: bool = conn
                            .query_row(
                                "SELECT current_setting('parquet_metadata_cache')",
                                [],
                                |row| row.get(0),
                            )
                            .unwrap();
                        let one: i64 = conn.query_row("SELECT 1", [], |row| row.get(0)).unwrap();
                        assert!(!loaded);
                        assert!(metadata);
                        assert_eq!(one, 1);
                    },
                );
                std::fs::remove_dir_all(root).unwrap();
            },
        );
    }

    #[test]
    fn query_cache_rejects_invalid_memory_disk_and_entry_limits() {
        isolated_environment_test(
            "query_cache_rejects_invalid_memory_disk_and_entry_limits",
            || {
                const LIMITS: [&str; 4] = [
                    "SPURDB_QUERY_CACHE_MEMORY_BYTES",
                    "SPURDB_QUERY_CACHE_MIN_FREE_DISK_BYTES",
                    "SPURDB_QUERY_SERVICE_CACHE_MAX_FILE_HANDLES",
                    "SPURDB_QUERY_SERVICE_CACHE_MAX_METADATA_FILES",
                ];
                let root = tempdir();
                for (variable, value) in [
                    (LIMITS[0], "1048575"),
                    (LIMITS[0], "abc"),
                    (LIMITS[1], "0"),
                    (LIMITS[1], "abc"),
                    (LIMITS[2], "0"),
                    (LIMITS[2], "abc"),
                    (LIMITS[3], "0"),
                    (LIMITS[3], "abc"),
                ] {
                    let mut vars = vec![
                        ("SPURDB_QUERY_FILE_CACHING_ENABLED", Some("on")),
                        ("SPURDB_QUERY_CACHE_DIR", Some(root.to_str().unwrap())),
                    ];
                    vars.extend(LIMITS.map(|limit| (limit, (limit == variable).then_some(value))));
                    temp_env::with_vars(vars, || {
                        assert!(
                            configure(&Connection::open_in_memory().unwrap()).is_err(),
                            "{variable}={value} accepted"
                        );
                    });
                }
                std::fs::remove_dir_all(root).unwrap();
            },
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repeated_parquet_queries_reuse_cached_remote_blocks() {
        use axum::http::{header, HeaderMap, Method, StatusCode};
        use axum::response::IntoResponse;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let root = tempdir();
        let path = directory(root.to_str().unwrap()).unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("INSTALL parquet; LOAD parquet; INSTALL httpfs; LOAD httpfs; INSTALL cache_httpfs FROM community; LOAD cache_httpfs;").unwrap();
        conn.execute_batch(
            &settings(
                &path,
                16 * BLOCK_BYTES,
                64 * BLOCK_BYTES,
                1024,
                DEFAULT_CACHE_ENTRIES,
                DEFAULT_CACHE_ENTRIES,
            )
            .unwrap(),
        )
        .unwrap();
        conn.execute_batch(&format!("COPY (SELECT range::BIGINT AS id FROM range(100000)) TO '{}/source.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);", quote(&path))).unwrap();
        let data = Arc::new(std::fs::read(root.join("source.parquet")).unwrap());
        let gets = Arc::new(AtomicUsize::new(0));
        let route = axum::routing::any({
            let gets = Arc::clone(&gets);
            move |method: Method, headers: HeaderMap| {
                let data = Arc::clone(&data);
                let gets = Arc::clone(&gets);
                async move {
                    let mut response = HeaderMap::new();
                    response.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
                    response.insert(header::ETAG, "\"immutable-fixture\"".parse().unwrap());
                    if method == Method::HEAD {
                        response.insert(
                            header::CONTENT_LENGTH,
                            data.len().to_string().parse().unwrap(),
                        );
                        return (StatusCode::OK, response, Vec::new()).into_response();
                    }
                    gets.fetch_add(1, Ordering::SeqCst);
                    if let Some(range) = headers.get(header::RANGE) {
                        let (start, end) = range
                            .to_str()
                            .unwrap()
                            .strip_prefix("bytes=")
                            .unwrap()
                            .split_once('-')
                            .unwrap();
                        let start: usize = start.parse().unwrap();
                        let end: usize = if end.is_empty() {
                            data.len() - 1
                        } else {
                            end.parse::<usize>().unwrap().min(data.len() - 1)
                        };
                        response.insert(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", data.len())
                                .parse()
                                .unwrap(),
                        );
                        return (
                            StatusCode::PARTIAL_CONTENT,
                            response,
                            data[start..=end].to_vec(),
                        )
                            .into_response();
                    }
                    (StatusCode::OK, response, data.as_ref().clone()).into_response()
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote = format!("http://{}/source.parquet", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().route("/source.parquet", route),
            )
            .await
            .unwrap();
        });
        let requests = Arc::clone(&gets);
        tokio::task::spawn_blocking(move || {
            conn.execute_batch(&format!("SET allow_persistent_secrets = false; SET allowed_directories = ['{}/']; SET allowed_paths = ['{remote}']; SET enable_external_access = false; SET lock_configuration = true;", quote(&path))).unwrap();
            let sql = format!("SELECT sum(id)::BIGINT FROM read_parquet('{remote}')");
            for attempt in 0..3 {
                let query = conn.try_clone().unwrap();
                let before = requests.load(Ordering::SeqCst);
                let sum: i64 = query.query_row(&sql, [], |r| r.get(0)).unwrap();
                assert_eq!(sum, 4_999_950_000);
                if attempt == 0 {
                    assert!(requests.load(Ordering::SeqCst) > before);
                } else {
                    assert_eq!(requests.load(Ordering::SeqCst), before, "warm query fetched remote data");
                }
            }
            let cached: i64 = conn.query_row("SELECT count(*) FROM cache_httpfs_cache_status_query()", [], |r| r.get(0)).unwrap();
            assert!(cached > 0);
            assert!(std::fs::read_dir(root.join("blocks")).unwrap().next().is_some());
            drop(conn);
            let disk = Connection::open_in_memory().unwrap();
            disk.execute_batch("LOAD parquet; LOAD httpfs; LOAD cache_httpfs;").unwrap();
            disk.execute_batch(&settings(&path, 16 * BLOCK_BYTES, 64 * BLOCK_BYTES, 1024, DEFAULT_CACHE_ENTRIES, DEFAULT_CACHE_ENTRIES).unwrap()).unwrap();
            disk.execute_batch(&format!("SET GLOBAL cache_httpfs_disk_cache_reader_enable_memory_cache = false; SET allow_persistent_secrets = false; SET allowed_directories = ['{}/']; SET allowed_paths = ['{remote}']; SET enable_external_access = false; SET lock_configuration = true;", quote(&path))).unwrap();
            let before = requests.load(Ordering::SeqCst);
            let sum: i64 = disk.query_row(&sql, [], |r| r.get(0)).unwrap();
            assert_eq!(sum, 4_999_950_000);
            assert_eq!(requests.load(Ordering::SeqCst), before, "disk-only cache fetched remote data");
            drop(disk);
            std::fs::remove_dir_all(root).unwrap();
        }).await.unwrap();
        server.abort();
    }

    #[cfg(unix)]
    #[test]
    fn rejects_a_cache_subdirectory_symlink_outside_the_root() {
        let root = tempdir();
        std::fs::create_dir(&root).unwrap();
        std::os::unix::fs::symlink(std::env::temp_dir(), root.join("blocks")).unwrap();
        assert!(directory(root.to_str().unwrap()).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cloned_query_connections_use_both_cache_tiers_after_configuration_lock() {
        let root = tempdir();
        let path = directory(root.to_str().unwrap()).unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("INSTALL cache_httpfs FROM community; LOAD cache_httpfs;")
            .unwrap();
        conn.execute_batch(
            &settings(
                &path,
                16 * BLOCK_BYTES,
                64 * BLOCK_BYTES,
                1024,
                DEFAULT_CACHE_ENTRIES,
                DEFAULT_CACHE_ENTRIES,
            )
            .unwrap(),
        )
        .unwrap();
        conn.execute_batch(&format!("SET allowed_directories = ['{}/']; SET enable_external_access = false; SET lock_configuration = true;", quote(&path))).unwrap();
        let query = conn.try_clone().unwrap();
        let cache_type: String = query
            .query_row("SELECT current_setting('cache_httpfs_type')", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(cache_type, "on_disk");
        for setting in [
            "cache_httpfs_disk_cache_reader_enable_memory_cache",
            "cache_httpfs_enable_metadata_cache",
            "cache_httpfs_enable_file_handle_cache",
            "cache_httpfs_enable_cache_validation",
            "parquet_metadata_cache",
        ] {
            let enabled: bool = query
                .query_row(&format!("SELECT current_setting('{setting}')"), [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert!(enabled, "{setting}");
        }
        let count: u64 = query
            .query_row(
                "SELECT current_setting('cache_httpfs_disk_cache_reader_mem_cache_block_count')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 16);
        let glob: bool = query
            .query_row(
                "SELECT current_setting('cache_httpfs_enable_glob_cache')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!glob);
        assert!(query
            .execute_batch("SET cache_httpfs_type = 'noop'")
            .is_err());
        drop(query);
        drop(conn);
        std::fs::remove_dir_all(root).unwrap();
    }
}
