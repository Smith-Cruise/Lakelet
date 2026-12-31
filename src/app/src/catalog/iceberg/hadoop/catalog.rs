use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::{DataFusionError, Result as DfResult, plan_err};
use flate2::{Compression, write::GzEncoder};
use futures::{TryStreamExt, future::ready};
use iceberg::Runtime;
use iceberg::compression::CompressionCodec;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent,
};
use opendal::{Entry, Operator};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use url::Url;

use super::IcebergHadoopCatalogConfig;
use crate::table_format::iceberg::iceberg_file_io::IcebergStorageFactory;
use lakelet_storage::storage::StorageManager;

const URI_PATH: &AsciiSet = &CONTROLS.add(b' ').add(b'%').add(b'#').add(b'?');
const SUFFIXES: [&str; 3] = [".metadata.json", ".gz.metadata.json", ".metadata.json.gz"];

#[derive(Debug)]
pub(super) struct HadoopCatalog {
    warehouse: String,
    // Local operators are rooted at the warehouse; remote operators at the bucket or NameNode root.
    prefix: String,
    operator: Operator,
    file_io: FileIO,
    local: bool,
}

fn io_error(error: opendal::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "Iceberg warehouse operation failed").with_source(error)
}

fn unsupported(operation: &str) -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        format!("Unsupported Hadoop catalog operation: {operation}"),
    )
}

fn component(name: &str) -> Result<&str> {
    if name.is_empty()
        || name.trim() != name
        || name == "."
        || name == ".."
        || name.contains(['/', '\\', '\0'])
    {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid warehouse path component: {name:?}"),
        ));
    }
    Ok(name)
}

fn namespace_path(ns: &NamespaceIdent) -> Result<&str> {
    if ns.len() != 1 {
        return Err(unsupported("multi-level namespaces"));
    }
    component(&ns[0])
}

fn version_number(name: &str) -> Option<u64> {
    let name = name.strip_prefix('v')?;
    SUFFIXES
        .iter()
        .find_map(|suffix| name.strip_suffix(suffix)?.parse().ok())
}

impl HadoopCatalog {
    pub(super) fn new(
        config: &IcebergHadoopCatalogConfig,
        storage_manager: Arc<StorageManager>,
    ) -> DfResult<Self> {
        let warehouse = &config.warehouse;
        let path = if Path::new(warehouse).is_absolute() {
            Path::new(warehouse).to_owned()
        } else {
            let url =
                Url::parse(warehouse).map_err(|e| DataFusionError::Configuration(e.to_string()))?;
            if url.query().is_some() || url.fragment().is_some() {
                return plan_err!("Warehouse URL cannot contain a query or fragment");
            }
            match url.scheme() {
                "file" => url.to_file_path().map_err(|_| {
                    DataFusionError::Configuration("Invalid local warehouse URL".into())
                })?,
                "s3" | "s3a" | "oss" | "hdfs" if url.host_str().is_some() => {
                    let operator = (*storage_manager.get_operator_for_location(warehouse)?).clone();
                    let prefix = percent_decode_str(url.path().trim_matches('/'))
                        .decode_utf8()
                        .map_err(|e| DataFusionError::Configuration(e.to_string()))?
                        .into_owned();
                    let file_io = FileIOBuilder::new(Arc::new(IcebergStorageFactory::new(
                        storage_manager,
                        false,
                    )))
                    .build();
                    return Ok(Self {
                        warehouse: url.to_string(),
                        prefix,
                        operator,
                        file_io,
                        local: false,
                    });
                }
                _ => return plan_err!("Unsupported Iceberg Hadoop warehouse: {warehouse}"),
            }
        };
        let root = path
            .to_str()
            .ok_or_else(|| DataFusionError::Configuration("Invalid UTF-8 warehouse path".into()))?;
        let operator = Operator::new(opendal::services::Fs::default().root(root))
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(Self {
            warehouse: root.to_owned(),
            prefix: String::new(),
            operator,
            file_io: FileIO::new_with_fs(),
            local: true,
        })
    }

    fn key(&self, relative: &str) -> String {
        if self.prefix.is_empty() {
            relative.to_string()
        } else {
            format!("{}/{relative}", self.prefix)
        }
    }

    fn location(&self, relative: &str) -> String {
        let root = self.warehouse.trim_end_matches('/');
        if self.local {
            format!("{root}/{relative}")
        } else {
            format!("{root}/{}", utf8_percent_encode(relative, URI_PATH))
        }
    }

    fn table_dir(ident: &TableIdent) -> Result<String> {
        Ok(format!(
            "{}/{}",
            namespace_path(&ident.namespace)?,
            component(&ident.name)?
        ))
    }

    async fn entries(&self, dir: &str) -> Result<Vec<Entry>> {
        match self.operator.list(&self.key(dir)).await {
            Ok(entries) => Ok(entries),
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(vec![]),
            Err(e) => Err(io_error(e)),
        }
    }

    async fn has_children(&self, key: &str) -> Result<bool> {
        let result = async {
            self.operator
                .lister_with(key)
                .limit(2)
                .await?
                .try_any(|entry| ready(entry.path() != key))
                .await
        }
        .await;
        match result {
            Ok(found) => Ok(found),
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(io_error(e)),
        }
    }

    async fn directories(&self, dir: &str) -> Result<Vec<String>> {
        let key = self.key(dir);
        let mut names: Vec<_> = self
            .entries(dir)
            .await?
            .into_iter()
            .filter(|entry| entry.metadata().is_dir() && entry.path() != key)
            .map(|entry| entry.name().trim_end_matches('/').to_string())
            .filter(|name| !name.is_empty())
            .collect();
        names.sort();
        Ok(names)
    }

    async fn version_file(&self, dir: &str, version: u64) -> Result<Option<String>> {
        for suffix in SUFFIXES {
            let path = format!("{dir}v{version}{suffix}");
            if self
                .operator
                .exists(&self.key(&path))
                .await
                .map_err(io_error)?
            {
                return Ok(Some(path));
            }
        }
        Ok(None)
    }

    async fn current_version(&self, ident: &TableIdent) -> Result<Option<(u64, String)>> {
        let dir = format!("{}/metadata/", Self::table_dir(ident)?);
        let hint = match self
            .operator
            .read(&self.key(&format!("{dir}version-hint.text")))
            .await
        {
            Ok(bytes) => std::str::from_utf8(&bytes.to_bytes())
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok()),
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => None,
            Err(e) => return Err(io_error(e)),
        };
        if let Some(mut version) = hint
            && let Some(mut file) = self.version_file(&dir, version).await?
        {
            while let Some(next) = version.checked_add(1) {
                let Some(next_file) = self.version_file(&dir, next).await? else {
                    break;
                };
                version = next;
                file = next_file;
            }
            return Ok(Some((version, file)));
        }

        Ok(self
            .entries(&dir)
            .await?
            .into_iter()
            .filter(|entry| entry.metadata().is_file())
            .filter_map(|entry| {
                Some((
                    version_number(entry.name())?,
                    format!("{dir}{}", entry.name()),
                ))
            })
            .max_by_key(|(version, _)| *version))
    }

    fn table(&self, ident: &TableIdent, path: &str, metadata: TableMetadata) -> Result<Table> {
        Table::builder()
            .identifier(ident.clone())
            .metadata(metadata)
            .metadata_location(self.location(path))
            .file_io(self.file_io.clone())
            .runtime(Runtime::try_current()?)
            .build()
    }

    async fn read_current(&self, ident: &TableIdent) -> Result<(u64, Table)> {
        let (version, path) = self
            .current_version(ident)
            .await?
            .ok_or_else(|| Error::new(ErrorKind::TableNotFound, ident.to_string()))?;
        let metadata = TableMetadata::read_from(&self.file_io, self.location(&path)).await?;
        Ok((version, self.table(ident, &path, metadata)?))
    }

    async fn publish(
        &self,
        ident: &TableIdent,
        version: u64,
        metadata: TableMetadata,
    ) -> Result<Table> {
        let dir = format!("{}/metadata", Self::table_dir(ident)?);
        let codec = metadata.metadata_compression_codec()?;
        let bytes = match codec {
            CompressionCodec::None => serde_json::to_vec(&metadata)?,
            CompressionCodec::Gzip(level) => {
                let mut encoder = GzEncoder::new(Vec::new(), Compression::new(level.into()));
                serde_json::to_writer(&mut encoder, &metadata)?;
                encoder.finish()?
            }
            _ => return Err(unsupported("metadata compression codec")),
        };
        let file = format!("{dir}/v{version}{}.metadata.json", codec.suffix()?);
        let table = self.table(ident, &file, metadata)?;
        let key = self.key(&file);
        if self.operator.info().capability().rename {
            let tmp = format!("{key}.tmp");
            self.operator.write(&tmp, bytes).await.map_err(io_error)?;
            self.operator.rename(&tmp, &key).await.map_err(io_error)?;
        } else {
            self.operator.write(&key, bytes).await.map_err(io_error)?;
        }
        self.operator
            .write(
                &self.key(&format!("{dir}/version-hint.text")),
                version.to_string(),
            )
            .await
            .map_err(|error| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("Committed metadata version {version} for {ident}, but failed to update version-hint.text"),
                )
                .with_source(error)
            })?;
        Ok(table)
    }

    pub(super) async fn drop_namespace_cascade(&self, ns: &NamespaceIdent) -> Result<()> {
        self.get_namespace(ns).await?;
        let dir = format!("{}/", namespace_path(ns)?);
        self.operator
            .delete_with(&self.key(&dir))
            .recursive(true)
            .await
            .map_err(io_error)
    }
}

#[async_trait]
impl Catalog for HadoopCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        if parent.is_some() {
            return Ok(Vec::new());
        }
        Ok(self
            .directories("")
            .await?
            .into_iter()
            .map(NamespaceIdent::new)
            .collect())
    }

    async fn create_namespace(
        &self,
        ns: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        if !properties.is_empty() {
            return Err(unsupported("namespace properties"));
        }
        let path = namespace_path(ns)?;
        if self.namespace_exists(ns).await? {
            return Err(Error::new(
                ErrorKind::NamespaceAlreadyExists,
                ns.to_string(),
            ));
        }
        // OpenDAL creates a directory marker for flat object stores.
        self.operator
            .create_dir(&self.key(&format!("{path}/")))
            .await
            .map_err(io_error)?;
        Ok(Namespace::new(ns.clone()))
    }

    async fn namespace_exists(&self, ns: &NamespaceIdent) -> Result<bool> {
        let dir = self.key(&format!("{}/", namespace_path(ns)?));
        if self.operator.exists(&dir).await.map_err(io_error)? {
            return Ok(true);
        }
        if self.local {
            return Ok(false);
        }
        // Object stores may hold tables under a prefix without a directory marker.
        self.has_children(&dir).await
    }

    async fn get_namespace(&self, ns: &NamespaceIdent) -> Result<Namespace> {
        if !self.namespace_exists(ns).await? {
            return Err(Error::new(ErrorKind::NamespaceNotFound, ns.to_string()));
        }
        Ok(Namespace::new(ns.clone()))
    }

    async fn drop_namespace(&self, ns: &NamespaceIdent) -> Result<()> {
        self.get_namespace(ns).await?;
        let dir = format!("{}/", namespace_path(ns)?);
        let key = self.key(&dir);
        if self.has_children(&key).await? {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Namespace {ns} is not empty"),
            ));
        }
        self.operator
            .delete_with(&key)
            .recursive(true)
            .await
            .map_err(io_error)
    }

    async fn list_tables(&self, ns: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.get_namespace(ns).await?;
        let mut tables = Vec::new();
        for name in self
            .directories(&format!("{}/", namespace_path(ns)?))
            .await?
        {
            let ident = TableIdent::new(ns.clone(), name);
            if self.table_exists(&ident).await? {
                tables.push(ident);
            }
        }
        Ok(tables)
    }

    async fn table_exists(&self, ident: &TableIdent) -> Result<bool> {
        Ok(self.current_version(ident).await?.is_some())
    }

    async fn load_table(&self, ident: &TableIdent) -> Result<Table> {
        Ok(self.read_current(ident).await?.1)
    }

    async fn create_table(
        &self,
        ns: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        self.get_namespace(ns).await?;
        if creation.name.contains('$') {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "The '$' separator is reserved for Iceberg metadata tables",
            ));
        }
        let ident = TableIdent::new(ns.clone(), creation.name.clone());
        if self.table_exists(&ident).await? {
            return Err(Error::new(ErrorKind::TableAlreadyExists, ident.to_string()));
        }
        creation.location = Some(self.location(&Self::table_dir(&ident)?));
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        self.publish(&ident, 1, metadata).await
    }

    async fn drop_table(&self, ident: &TableIdent) -> Result<()> {
        if !self.table_exists(ident).await? {
            return Err(Error::new(ErrorKind::TableNotFound, ident.to_string()));
        }
        let dir = format!("{}/", Self::table_dir(ident)?);
        self.operator
            .delete_with(&self.key(&dir))
            .recursive(true)
            .await
            .map_err(io_error)
    }

    async fn update_table(&self, mut commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        let (version, current) = self.read_current(&ident).await?;
        for requirement in commit.take_requirements() {
            requirement.check(Some(current.metadata()))?;
        }
        let mut builder = current
            .metadata()
            .clone()
            .into_builder(Some(current.metadata_location_result()?.to_string()));
        for update in commit.take_updates() {
            builder = update.apply(builder)?;
        }
        let next = version
            .checked_add(1)
            .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "Metadata version overflow"))?;
        self.publish(&ident, next, builder.build()?.metadata).await
    }

    async fn update_namespace(&self, _: &NamespaceIdent, _: HashMap<String, String>) -> Result<()> {
        Err(unsupported("update namespace"))
    }
    async fn purge_table(&self, _: &TableIdent) -> Result<()> {
        Err(unsupported("purge table"))
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
        Err(unsupported("rename table"))
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
        Err(unsupported("register table"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use lakelet_storage::s3_storage::S3Storage;
    use lakelet_storage::storage::{StorageConfig, StorageConfigs, StorageManager};
    use tempfile::TempDir;

    fn local_config(warehouse: String) -> IcebergHadoopCatalogConfig {
        IcebergHadoopCatalogConfig { warehouse }
    }

    fn simple_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap()
    }

    #[test]
    fn test_warehouse_parsing_local_and_remote_schemes() {
        let temp = TempDir::new().unwrap();
        let abs = temp.path().to_str().unwrap().to_string();
        let file_uri = Url::from_directory_path(temp.path()).unwrap().to_string();

        assert!(
            HadoopCatalog::new(&local_config(abs), Arc::new(StorageManager::default())).is_ok()
        );
        assert!(
            HadoopCatalog::new(&local_config(file_uri), Arc::new(StorageManager::default()))
                .is_ok()
        );
        assert!(
            HadoopCatalog::new(
                &local_config("hdfs://namenode:8020/warehouse".to_string()),
                Arc::new(StorageManager::default()),
            )
            .is_ok()
        );

        let s3_config = IcebergHadoopCatalogConfig {
            warehouse: "s3://bucket/prefix/warehouse".to_string(),
        };
        let storage_manager = Arc::new(
            StorageManager::from_configs(&StorageConfigs::from([(
                "s3_bucket".to_string(),
                StorageConfig::S3(S3Storage {
                    region: Some("us-east-1".to_string()),
                    scopes: vec!["s3://bucket/".to_string()],
                    ..Default::default()
                }),
            )]))
            .unwrap(),
        );
        let cat = HadoopCatalog::new(&s3_config, storage_manager).unwrap();
        assert_eq!(cat.prefix, "prefix/warehouse");
        assert!(!cat.local);

        for invalid in [
            "relative/path",
            "s3://bucket/warehouse?foo=bar",
            "s3://bucket/warehouse#frag",
            "gcs://bucket/warehouse",
        ] {
            assert!(
                HadoopCatalog::new(
                    &local_config(invalid.to_string()),
                    Arc::new(StorageManager::default()),
                )
                .is_err(),
                "expected error for {invalid}"
            );
        }
    }

    #[test]
    fn test_component_and_namespace_validation() {
        for bad in ["", " ", "a ", " a", ".", "..", "a/b", "a\\b", "a\0b"] {
            assert!(component(bad).is_err(), "expected error for {bad:?}");
        }
        assert!(namespace_path(&NamespaceIdent::from_strs(["a", "b"]).unwrap()).is_err());
        assert_eq!(version_number("v1.metadata.json"), Some(1));
        assert_eq!(version_number("v12.gz.metadata.json"), Some(12));
        assert_eq!(version_number("v3.metadata.json.gz"), Some(3));
        assert_eq!(version_number("v4.metadata.json.tmp"), None);
    }

    #[tokio::test]
    async fn test_hadoop_catalog_crud_and_drop() {
        let temp = TempDir::new().unwrap();
        let catalog = HadoopCatalog::new(
            &local_config(temp.path().to_str().unwrap().to_string()),
            Arc::new(StorageManager::default()),
        )
        .unwrap();
        let ns = NamespaceIdent::new("sales".to_string());

        assert!(!catalog.namespace_exists(&ns).await.unwrap());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        assert!(catalog.namespace_exists(&ns).await.unwrap());
        assert_eq!(
            catalog.list_namespaces(None).await.unwrap(),
            vec![ns.clone()]
        );

        let creation = TableCreation::builder()
            .name("orders".to_string())
            .schema(simple_schema())
            .properties(HashMap::from([(
                "write.metadata.compression-codec".to_string(),
                "gzip".to_string(),
            )]))
            .build();
        let table = catalog.create_table(&ns, creation).await.unwrap();
        assert!(
            table
                .metadata_location()
                .unwrap()
                .ends_with("v1.gz.metadata.json")
        );

        let ident = TableIdent::new(ns.clone(), "orders".to_string());
        assert!(catalog.table_exists(&ident).await.unwrap());
        assert_eq!(catalog.list_tables(&ns).await.unwrap(), vec![ident.clone()]);
        assert_eq!(
            catalog.load_table(&ident).await.unwrap().identifier(),
            &ident
        );

        // Non-empty namespace cannot be dropped without cascade.
        assert!(catalog.drop_namespace(&ns).await.is_err());

        // Drop table, then drop empty namespace.
        catalog.drop_table(&ident).await.unwrap();
        assert!(!catalog.table_exists(&ident).await.unwrap());
        assert!(catalog.list_tables(&ns).await.unwrap().is_empty());

        catalog.drop_namespace(&ns).await.unwrap();
        assert!(!catalog.namespace_exists(&ns).await.unwrap());

        // Recreate with table and drop with cascade.
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let creation = TableCreation::builder()
            .name("orders".to_string())
            .schema(simple_schema())
            .build();
        catalog.create_table(&ns, creation).await.unwrap();
        catalog.drop_namespace_cascade(&ns).await.unwrap();
        assert!(!catalog.namespace_exists(&ns).await.unwrap());
    }

    #[tokio::test]
    async fn test_object_store_namespace_exists_without_directory_marker() {
        let operator = Operator::new(opendal::services::Memory::default()).unwrap();
        operator
            .write("wh/ext_ns/tbl/metadata/v1.metadata.json", "{}")
            .await
            .unwrap();
        let catalog = HadoopCatalog {
            warehouse: "s3://bucket/wh".to_string(),
            prefix: "wh".to_string(),
            operator,
            file_io: FileIO::new_with_fs(),
            local: false,
        };
        let ns = NamespaceIdent::new("ext_ns".to_string());
        assert!(catalog.namespace_exists(&ns).await.unwrap());
        assert!(
            !catalog
                .namespace_exists(&NamespaceIdent::new("missing".to_string()))
                .await
                .unwrap()
        );
    }
}
