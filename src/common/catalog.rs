// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::error::SinkError;
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use std::collections::HashMap;
use std::sync::Arc;

/// Shares one S3 credential across opendal operators, which are built per file operation.
pub struct CachedAwsCredential<P> {
    inner: P,
    cached: tokio::sync::Mutex<Option<iceberg_storage_opendal::AwsCredential>>,
}

impl<P> CachedAwsCredential<P> {
    pub fn new(inner: P) -> Self {
        Self {
            inner,
            cached: tokio::sync::Mutex::new(None),
        }
    }
}

impl<P> std::fmt::Debug for CachedAwsCredential<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CachedAwsCredential")
    }
}

impl<P> reqsign_core::ProvideCredential for CachedAwsCredential<P>
where
    P: reqsign_core::ProvideCredential<Credential = iceberg_storage_opendal::AwsCredential>,
{
    type Credential = iceberg_storage_opendal::AwsCredential;

    async fn provide_credential(
        &self,
        ctx: &reqsign_core::Context,
    ) -> reqsign_core::Result<Option<Self::Credential>> {
        use reqsign_core::SigningCredential;
        // Held across the load so concurrent misses make one STS call.
        let mut cached = self.cached.lock().await;
        if let Some(c) = cached.as_ref().filter(|c| c.is_valid()) {
            return Ok(Some(c.clone()));
        }
        let fresh = self.inner.provide_credential(ctx).await?;
        cached.clone_from(&fresh);
        Ok(fresh)
    }
}

/// opendal's default chain, cached; skipped for REST, whose vended keys arrive as props.
fn opendal_factory(
    shared_credential: bool,
) -> iceberg_storage_opendal::OpenDalResolvingStorageFactory {
    let factory = iceberg_storage_opendal::OpenDalResolvingStorageFactory::new();
    if !shared_credential {
        return factory;
    }
    factory.with_s3_credential_loader(iceberg_storage_opendal::CustomAwsCredentialLoader::new(
        CachedAwsCredential::new(reqsign_aws_v4::DefaultCredentialProvider::new()),
    ))
}

fn storage_factory(shared_credential: bool) -> Arc<dyn iceberg::io::StorageFactory> {
    Arc::new(opendal_factory(shared_credential))
}

/// Loads the catalog without building a sink, which would create a missing table.
pub async fn catalog_from_config(
    cfg: &crate::common::config::IcebergConfig,
) -> Result<Arc<dyn Catalog>, SinkError> {
    use iceberg::CatalogBuilder;

    // The default sqlite catalog lives inside the warehouse, so the directory must exist first.
    if let Some(dir) = crate::common::config::local_path(&cfg.warehouse) {
        std::fs::create_dir_all(&dir)
            .map_err(|e| SinkError::Storage(format!("create warehouse {dir}: {e}")))?;
    }

    let mut props = HashMap::from([("warehouse".to_string(), cfg.warehouse.clone())]);
    if let Some(uri) = &cfg.catalog_uri {
        props.insert("uri".to_string(), uri.clone());
    }
    if cfg.s3_path_style_access {
        props.insert(
            iceberg::io::S3_PATH_STYLE_ACCESS.to_string(),
            "true".to_string(),
        );
    }

    let storage = storage_factory(cfg.catalog != crate::common::config::CatalogKind::Rest);

    let inner: Arc<dyn Catalog> = match cfg.catalog {
        // Not durable: a restart orphans every committed file.
        crate::common::config::CatalogKind::Memory => {
            let mut memory_props = props;
            memory_props.insert(
                iceberg::memory::MEMORY_CATALOG_WAREHOUSE.to_string(),
                cfg.warehouse.clone(),
            );
            Arc::new(
                iceberg::memory::MemoryCatalogBuilder::default()
                    .with_storage_factory(Arc::clone(&storage))
                    .load(cfg.catalog.as_str(), memory_props)
                    .await
                    .map_err(|e| SinkError::Storage(format!("build memory catalog: {e}")))?,
            )
        }
        crate::common::config::CatalogKind::Rest => Arc::new(
            iceberg_catalog_rest::RestCatalogBuilder::default()
                .with_storage_factory(Arc::clone(&storage))
                .load(cfg.catalog.as_str(), props)
                .await
                .map_err(|e| SinkError::Storage(format!("load rest catalog: {e}")))?,
        ),
        crate::common::config::CatalogKind::Glue => Arc::new(
            iceberg_catalog_glue::GlueCatalogBuilder::default()
                .with_storage_factory(Arc::clone(&storage))
                .load(cfg.catalog.as_str(), props)
                .await
                .map_err(|e| SinkError::Storage(format!("load glue catalog: {e}")))?,
        ),
        crate::common::config::CatalogKind::Sql => {
            props.insert(
                iceberg_catalog_sql::SQL_CATALOG_PROP_BIND_STYLE.to_string(),
                "QMark".to_string(),
            );
            Arc::new(
                iceberg_catalog_sql::SqlCatalogBuilder::default()
                    .with_storage_factory(Arc::clone(&storage))
                    .load(cfg.catalog.as_str(), props)
                    .await
                    .map_err(|e| SinkError::Storage(format!("load sql catalog: {e}")))?,
            )
        }
    };
    Ok(Arc::new(TimeoutCatalog::new(inner, cfg.catalog_timeout)))
}

/// Bounds every catalog call: the Glue SDK client has no read timeout, so a dead connection hangs.
#[derive(Debug)]
pub struct TimeoutCatalog {
    inner: Arc<dyn Catalog>,
    limit: std::time::Duration,
}

impl TimeoutCatalog {
    pub fn new(inner: Arc<dyn Catalog>, limit: std::time::Duration) -> Self {
        Self { inner, limit }
    }

    async fn bounded<T>(
        &self,
        what: &str,
        call: impl std::future::Future<Output = iceberg::Result<T>>,
    ) -> iceberg::Result<T> {
        // Unexpected: a timed-out mutation may still land, so commits treat it as ambiguous.
        tokio::time::timeout(self.limit, call)
            .await
            .unwrap_or_else(|_| {
                Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    format!("catalog {what} timed out after {:?}", self.limit),
                ))
            })
    }
}

#[async_trait::async_trait]
impl Catalog for TimeoutCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.bounded("list_namespaces", self.inner.list_namespaces(parent))
            .await
    }
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.bounded(
            "create_namespace",
            self.inner.create_namespace(namespace, properties),
        )
        .await
    }
    async fn get_namespace(
        &self,
        namespace: &NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.bounded("get_namespace", self.inner.get_namespace(namespace))
            .await
    }
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.bounded("namespace_exists", self.inner.namespace_exists(namespace))
            .await
    }
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.bounded(
            "update_namespace",
            self.inner.update_namespace(namespace, properties),
        )
        .await
    }
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.bounded("drop_namespace", self.inner.drop_namespace(namespace))
            .await
    }
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.bounded("list_tables", self.inner.list_tables(namespace))
            .await
    }
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.bounded("create_table", self.inner.create_table(namespace, creation))
            .await
    }
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.bounded("load_table", self.inner.load_table(table))
            .await
    }
    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.bounded("drop_table", self.inner.drop_table(table))
            .await
    }
    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.bounded("purge_table", self.inner.purge_table(table))
            .await
    }
    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.bounded("table_exists", self.inner.table_exists(table))
            .await
    }
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.bounded("rename_table", self.inner.rename_table(src, dest))
            .await
    }
    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.bounded(
            "register_table",
            self.inner.register_table(table, metadata_location),
        )
        .await
    }
    async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        self.bounded("update_table", self.inner.update_table(commit))
            .await
    }
}

#[cfg(any(test, feature = "test-util"))]
pub async fn memory_catalog(warehouse: &str) -> Result<Arc<dyn Catalog>, SinkError> {
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::CatalogBuilder;

    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "spurdb",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse.to_string())]),
        )
        .await
        .map_err(|e| SinkError::Storage(format!("build memory catalog: {e}")))?;
    Ok(Arc::new(catalog))
}

/// A catalog keeps a table's first location, so a changed `--storage-path` would be ignored.
pub fn check_table_location(table: &Table, expected: Option<&str>) -> Result<(), SinkError> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let actual = table.metadata().location();
    if actual.trim_end_matches('/') == expected.trim_end_matches('/') {
        return Ok(());
    }
    Err(SinkError::Storage(format!(
        "table {} is already in the catalog at {actual}, but --storage-path places it at \
         {expected}; start with the original --storage-path, or use another \
         SPURDB_DATABASE_NAME, SPURDB_TRACE_TABLE_NAME or catalog",
        table.identifier()
    )))
}

pub async fn ensure_namespace(catalog: &dyn Catalog, namespace: &str) -> Result<(), SinkError> {
    let ns = NamespaceIdent::new(namespace.to_string());
    if catalog
        .namespace_exists(&ns)
        .await
        .map_err(|e| SinkError::Storage(format!("namespace_exists: {e}")))?
    {
        return Ok(());
    }
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .map(|_| ())
        .map_err(|e| SinkError::Storage(format!("create_namespace: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Debug, Default)]
    struct CountingCreds {
        loads: Arc<std::sync::atomic::AtomicUsize>,
        ttl: Option<std::time::Duration>,
    }

    impl reqsign_core::ProvideCredential for CountingCreds {
        type Credential = iceberg_storage_opendal::AwsCredential;

        async fn provide_credential(
            &self,
            _: &reqsign_core::Context,
        ) -> reqsign_core::Result<Option<Self::Credential>> {
            self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Some(iceberg_storage_opendal::AwsCredential {
                access_key_id: "ak".into(),
                secret_access_key: "sk".into(),
                session_token: None,
                expires_in: self.ttl.map(|t| reqsign_core::time::Timestamp::now() + t),
            }))
        }
    }

    /// Answers every request 404 so `exists` signs and sends one real request.
    async fn not_found_s3() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let mut seen = Vec::new();
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            return;
                        }
                        seen.extend_from_slice(&buf[..n]);
                        while let Some(end) = seen.windows(4).position(|w| w == b"\r\n\r\n") {
                            seen.drain(..end + 4);
                            let resp = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
                            if sock.write_all(resp).await.is_err() {
                                return;
                            }
                        }
                    }
                });
            }
        });
        format!("http://{addr}")
    }

    async fn s3_exists_n_times(ttl: Option<std::time::Duration>, n: usize) -> usize {
        let loads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let creds = CountingCreds {
            loads: Arc::clone(&loads),
            ttl,
        };
        let factory = iceberg_storage_opendal::OpenDalResolvingStorageFactory::new()
            .with_s3_credential_loader(iceberg_storage_opendal::CustomAwsCredentialLoader::new(
                CachedAwsCredential::new(creds),
            ));
        let io = iceberg::io::FileIOBuilder::new(Arc::new(factory))
            .with_prop(iceberg::io::S3_ENDPOINT, not_found_s3().await)
            .with_prop(iceberg::io::S3_REGION, "us-east-1")
            .with_prop(iceberg::io::S3_PATH_STYLE_ACCESS, "true")
            .build();
        for i in 0..n {
            assert!(!io
                .exists(format!("s3://bucket/meta/{i}.json"))
                .await
                .unwrap());
        }
        loads.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[tokio::test]
    async fn a_glue_call_on_a_connection_that_never_answers_times_out() {
        use iceberg::CatalogBuilder;
        // Accepts and reads, never writes: the SDK has no read timeout, so only the wrapper ends it.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let glue = iceberg_catalog_glue::GlueCatalogBuilder::default()
            .load(
                "glue",
                HashMap::from([
                    ("uri".to_string(), uri),
                    ("warehouse".to_string(), "s3://bucket/wh".to_string()),
                    ("region_name".to_string(), "us-east-1".to_string()),
                    ("aws_access_key_id".to_string(), "ak".to_string()),
                    ("aws_secret_access_key".to_string(), "sk".to_string()),
                ]),
            )
            .await
            .unwrap();
        let catalog = TimeoutCatalog::new(Arc::new(glue), std::time::Duration::from_millis(500));
        let ident = TableIdent::new(NamespaceIdent::new("ns".into()), "t".into());
        let started = std::time::Instant::now();
        let err = catalog.load_table(&ident).await.unwrap_err();
        assert_eq!(err.kind(), iceberg::ErrorKind::Unexpected);
        assert!(err.to_string().contains("timed out after"), "{err}");
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[tokio::test]
    async fn s3_path_style_access_reaches_the_file_io_properties() {
        use crate::common::config::{CatalogKind, IcebergConfig};
        let dir = std::env::temp_dir().join(format!(
            "spurdb-path-style-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = |on| IcebergConfig {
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
        let props = |on| {
            let cfg = cfg(on);
            let dir = dir.clone();
            async move {
                let catalog = catalog_from_config(&cfg).await.unwrap();
                ensure_namespace(catalog.as_ref(), "test").await.unwrap();
                let (_, table) = crate::writer::iceberg::table::open_table(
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
        };
        let on = props(true).await;
        assert_eq!(
            on.get(iceberg::io::S3_PATH_STYLE_ACCESS)
                .map(String::as_str),
            Some("true")
        );
        let off = props(false).await;
        assert!(!off.contains_key(iceberg::io::S3_PATH_STYLE_ACCESS));
    }

    #[tokio::test]
    async fn s3_operations_share_one_credential_load() {
        // opendal builds an operator per call; the credential must not follow it.
        assert_eq!(s3_exists_n_times(None, 20).await, 1);
    }

    #[tokio::test]
    async fn s3_credential_reloads_inside_the_expiry_window() {
        // 60 s left is inside reqsign's 120 s refresh margin, so every call reloads.
        let ttl = Some(std::time::Duration::from_secs(60));
        assert_eq!(s3_exists_n_times(ttl, 5).await, 5);
    }
}
