use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::io::{
    CLIENT_REGION, FileMetadata, FileRead, FileWrite, InputFile, OSS_ACCESS_KEY_ID,
    OSS_ACCESS_KEY_SECRET, OSS_ENDPOINT, OutputFile, S3_ACCESS_KEY_ID, S3_ENDPOINT,
    S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use lakelet_storage::oss_storage::OSSStorage;
use lakelet_storage::s3_storage::S3Storage;
use lakelet_storage::storage::{self, OSS_SCHEMA, S3_SCHEMA, S3A_SCHEMA, StorageManager};
use opendal::Operator;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct IcebergStorageFactory {
    storage_manager: Arc<StorageManager>,
    use_vended_credentials: bool,
}

impl IcebergStorageFactory {
    pub(crate) fn new(storage_manager: Arc<StorageManager>, use_vended_credentials: bool) -> Self {
        Self {
            storage_manager,
            use_vended_credentials,
        }
    }
}

#[typetag::serde]
impl StorageFactory for IcebergStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let (vended_s3, vended_oss) = if self.use_vended_credentials {
            extract_vended_credentials(config)
        } else {
            (None, None)
        };
        Ok(Arc::new(LakeletIcebergStorage::new(
            self.storage_manager.clone(),
            vended_s3,
            vended_oss,
        )))
    }
}

/// Extract vended credentials from Iceberg FileIO properties.
///
/// A scheme counts as vended only when its key pair is complete: FileIO
/// properties are the catalog's response merged with our own catalog
/// properties, so they also carry the bearer token, the access-delegation
/// header and possibly a bare `s3.region` / `client.region`. A non-empty
/// property map says nothing on its own.
fn extract_vended_credentials(config: &StorageConfig) -> (Option<S3Storage>, Option<OSSStorage>) {
    let vended_s3 =
        pair(config, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY).map(|(access_key, secret_key)| {
            S3Storage {
                // iceberg-rust gives `client.region` precedence over
                // `s3.region`; mirror it so both vending styles work.
                region: prop(config, CLIENT_REGION).or_else(|| prop(config, S3_REGION)),
                endpoint: prop(config, S3_ENDPOINT),
                access_key: Some(access_key),
                secret_key: Some(secret_key),
                session_token: prop(config, S3_SESSION_TOKEN),
                path_style_access: path_style(config),
                scopes: Vec::new(),
            }
        });
    let vended_oss =
        pair(config, OSS_ACCESS_KEY_ID, OSS_ACCESS_KEY_SECRET).map(|(access_key, secret_key)| {
            OSSStorage {
                endpoint: prop(config, OSS_ENDPOINT),
                access_key: Some(access_key),
                secret_key: Some(secret_key),
                path_style_access: false,
                scopes: Vec::new(),
            }
        });
    (vended_s3, vended_oss)
}

fn prop(config: &StorageConfig, key: &str) -> Option<String> {
    config
        .get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn pair(config: &StorageConfig, id_key: &str, secret_key: &str) -> Option<(String, String)> {
    Some((prop(config, id_key)?, prop(config, secret_key)?))
}

fn path_style(config: &StorageConfig) -> bool {
    prop(config, S3_PATH_STYLE_ACCESS).is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LakeletIcebergStorage {
    storage_manager: Arc<StorageManager>,
    vended_s3: Option<S3Storage>,
    vended_oss: Option<OSSStorage>,
    /// Vended operators cached per `scheme://authority`. Non-vended locations
    /// delegate directly to `storage_manager.get_operator_for_location`,
    /// which caches operators globally across catalogs and table formats.
    #[serde(skip)]
    vended_operators: Arc<Mutex<HashMap<String, Arc<Operator>>>>,
}

impl LakeletIcebergStorage {
    fn new(
        storage_manager: Arc<StorageManager>,
        vended_s3: Option<S3Storage>,
        vended_oss: Option<OSSStorage>,
    ) -> Self {
        Self {
            storage_manager,
            vended_s3,
            vended_oss,
            vended_operators: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Resolve a full location (`scheme://authority/path`) into the operator
    /// serving its credentials and authority, plus the storage-relative path.
    ///
    /// Credential priority per location:
    /// 1. Vended credentials from the REST catalog (when enabled and complete).
    /// 2. Global `StorageManager` longest-prefix scope match.
    /// 3. OpenDAL's default credential chain.
    fn resolve(&self, location: &str) -> Result<(Arc<Operator>, String)> {
        let (scheme, authority) =
            storage::parse_location_schema_authority(location).map_err(|error| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!("Invalid storage location: {location}"),
                )
                .with_source(error)
            })?;

        let authority_prefix = format!("{scheme}://{authority}");
        let operator =
            match (scheme.as_str(), &self.vended_s3, &self.vended_oss) {
                (S3_SCHEMA | S3A_SCHEMA, Some(vended), _) => self
                    .get_or_build_vended(&authority_prefix, || vended.build_operator(&authority))?,
                (OSS_SCHEMA, _, Some(vended)) => self
                    .get_or_build_vended(&authority_prefix, || vended.build_operator(&authority))?,
                _ => self
                    .storage_manager
                    .get_operator_for_location(location)
                    .map_err(|error| {
                        Error::new(
                            ErrorKind::Unexpected,
                            format!("Failed to build operator for {authority_prefix}"),
                        )
                        .with_source(error)
                    })?,
            };

        let relative_path = get_relative_path(location, &authority_prefix)?;
        Ok((operator, relative_path))
    }

    fn get_or_build_vended(
        &self,
        authority_prefix: &str,
        build: impl FnOnce() -> datafusion::common::Result<Operator>,
    ) -> Result<Arc<Operator>> {
        if let Some(op) = self
            .vended_operators
            .lock()
            .unwrap()
            .get(authority_prefix)
            .cloned()
        {
            return Ok(op);
        }
        let op = Arc::new(build().map_err(|error| {
            Error::new(
                ErrorKind::Unexpected,
                format!("Failed to build operator for {authority_prefix}"),
            )
            .with_source(error)
        })?);
        let mut operators = self.vended_operators.lock().unwrap();
        Ok(Arc::clone(
            operators.entry(authority_prefix.to_string()).or_insert(op),
        ))
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for LakeletIcebergStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (op, path) = self.resolve(path)?;
        op.exists(&path)
            .await
            .map_err(|error| from_opendal_error("check file existence", error))
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (op, path) = self.resolve(path)?;
        let meta = op
            .stat(&path)
            .await
            .map_err(|error| from_opendal_error("read file metadata", error))?;
        Ok(FileMetadata {
            size: meta.content_length(),
        })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (op, path) = self.resolve(path)?;
        Ok(op
            .read(&path)
            .await
            .map_err(|error| from_opendal_error("read file", error))?
            .to_bytes())
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (op, path) = self.resolve(path)?;
        Ok(Box::new(LakeletFileReader(
            op.reader(&path)
                .await
                .map_err(|error| from_opendal_error("open file", error))?,
        )))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let (op, path) = self.resolve(path)?;
        op.write(&path, bs)
            .await
            .map_err(|error| from_opendal_error("write file", error))?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let (op, path) = self.resolve(path)?;
        Ok(Box::new(LakeletFileWriter {
            inner: op
                .writer(&path)
                .await
                .map_err(|error| from_opendal_error("open file for write", error))?,
            bytes_written: 0,
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let (op, path) = self.resolve(path)?;
        op.delete(&path)
            .await
            .map_err(|error| from_opendal_error("delete file", error))
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let (op, path) = self.resolve(path)?;
        let path = if path.ends_with('/') {
            path
        } else {
            format!("{path}/")
        };
        op.delete_with(&path)
            .recursive(true)
            .await
            .map_err(|error| from_opendal_error("delete prefix", error))
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> Result<()> {
        // Paths may span several authorities or scopes; keep one deleter per operator instance.
        let mut deleters: HashMap<usize, opendal::Deleter> = HashMap::new();
        while let Some(location) = paths.next().await {
            let (op, path) = self.resolve(&location)?;
            let key = Arc::as_ptr(&op) as usize;
            let deleter = match deleters.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                    op.deleter()
                        .await
                        .map_err(|error| from_opendal_error("create deleter", error))?,
                ),
            };
            deleter
                .delete(path)
                .await
                .map_err(|error| from_opendal_error("delete file", error))?;
        }
        for (_, mut deleter) in deleters {
            deleter
                .close()
                .await
                .map_err(|error| from_opendal_error("close deleter", error))?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.resolve(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.resolve(path)?;
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

// Newtype wrappers: iceberg's FileRead/FileWrite cannot be implemented
// directly on opendal's Reader/Writer due to orphan rules.
struct LakeletFileReader(opendal::Reader);

#[async_trait]
impl FileRead for LakeletFileReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        Ok(self
            .0
            .read(range)
            .await
            .map_err(|error| from_opendal_error("read file range", error))?
            .to_bytes())
    }
}

struct LakeletFileWriter {
    inner: opendal::Writer,
    bytes_written: u64,
}

#[async_trait]
impl FileWrite for LakeletFileWriter {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let len = bs.len() as u64;
        self.inner
            .write(bs)
            .await
            .map_err(|error| from_opendal_error("write file", error))?;
        self.bytes_written += len;
        Ok(())
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        let metadata = self
            .inner
            .close()
            .await
            .map_err(|error| from_opendal_error("close file", error))?;
        // Some object stores omit the size in the write response.
        let reported_size = metadata.content_length();
        if reported_size != 0 && reported_size != self.bytes_written {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "File size mismatch: wrote {} bytes, storage reported {reported_size}",
                    self.bytes_written
                ),
            ));
        }
        Ok(FileMetadata {
            size: self.bytes_written,
        })
    }
}

/// Strip the `scheme://authority/` prefix and percent-decode the rest.
fn get_relative_path(location: &str, prefix: &str) -> Result<String> {
    let rest = location.strip_prefix(prefix).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Location {location} does not start with {prefix}"),
        )
    })?;

    percent_decode_str(rest.trim_start_matches('/'))
        .decode_utf8()
        .map(|path| path.into_owned())
        .map_err(|error| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Invalid storage path: {location}"),
            )
            .with_source(error)
        })
}

fn from_opendal_error(operation: &str, error: opendal::Error) -> Error {
    Error::new(ErrorKind::Unexpected, format!("Failed to {operation}")).with_source(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lakelet_storage::storage::{StorageConfig as LakeletStorageConfig, StorageConfigs};

    fn manager_for_s3(scope: &str, region: &str, access_key: Option<&str>) -> Arc<StorageManager> {
        Arc::new(
            StorageManager::from_configs(&StorageConfigs::from([(
                "s3_cfg".to_string(),
                LakeletStorageConfig::S3(S3Storage {
                    region: Some(region.to_string()),
                    endpoint: None,
                    access_key: access_key.map(str::to_string),
                    secret_key: access_key.map(|_| "cfg-sk".to_string()),
                    session_token: None,
                    path_style_access: false,
                    scopes: vec![scope.to_string()],
                }),
            )]))
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn writer_close_returns_file_size() -> Result<()> {
        let operator = Operator::new(opendal::services::Memory::default()).unwrap();
        let mut writer = LakeletFileWriter {
            inner: operator.writer("data").await.unwrap(),
            bytes_written: 0,
        };
        writer.write(Bytes::from_static(b"abc")).await?;
        writer.write(Bytes::from_static(b"de")).await?;
        assert_eq!(writer.close().await?.size, 5);
        assert_eq!(operator.read("data").await.unwrap().to_bytes(), "abcde");
        Ok(())
    }

    fn resolve_relative(location: &str, prefix: &str) -> String {
        get_relative_path(location, prefix).unwrap()
    }

    #[test]
    fn test_relative_path_hdfs() {
        assert_eq!(
            resolve_relative(
                "hdfs://namenode:8020/warehouse/db/table/metadata.json",
                "hdfs://namenode:8020"
            ),
            "warehouse/db/table/metadata.json"
        );
    }

    #[test]
    fn test_relative_path_s3() {
        assert_eq!(
            resolve_relative("s3://bucket/warehouse/db/table/data.parquet", "s3://bucket"),
            "warehouse/db/table/data.parquet"
        );
    }

    #[test]
    fn test_relative_path_decodes_url_encoding() {
        assert_eq!(
            resolve_relative(
                "hdfs://namenode:8020/warehouse/table%20name/metadata.json",
                "hdfs://namenode:8020"
            ),
            "warehouse/table name/metadata.json"
        );
    }

    #[test]
    fn test_relative_path_rejects_prefix_mismatch() {
        let error =
            get_relative_path("s3://other/warehouse/data.parquet", "s3://bucket").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
    }

    #[test]
    fn test_resolve_with_storage_manager_and_without_config() {
        let storage_manager = Arc::new(
            StorageManager::from_configs(&StorageConfigs::from([(
                "s3_cfg".to_string(),
                LakeletStorageConfig::S3(S3Storage {
                    region: Some("us-east-1".to_string()),
                    scopes: vec!["s3://bucket/".to_string(), "s3a://bucket/".to_string()],
                    ..Default::default()
                }),
            )]))
            .unwrap(),
        );
        let storage = LakeletIcebergStorage::new(storage_manager, None, None);
        for location in [
            "s3://bucket/warehouse/metadata.json",
            "s3a://bucket/warehouse/metadata.json",
        ] {
            let (op, path) = storage.resolve(location).unwrap();
            assert_eq!(op.info().scheme(), "s3", "{location}");
            assert_eq!(path, "warehouse/metadata.json", "{location}");
        }

        // OSS without an endpoint fails with OpenDAL's config error.
        let error = LakeletIcebergStorage::new(Arc::new(StorageManager::default()), None, None)
            .resolve("oss://bucket/warehouse/metadata.json")
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(
            error.to_string().contains("Failed to build operator"),
            "{error}"
        );
    }

    #[test]
    fn test_vended_credentials_priority_and_disable() {
        let config = |props: &[(&str, &str)]| {
            StorageConfig::from_props(
                props
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect(),
            )
        };
        let vended_pair = [
            (S3_ACCESS_KEY_ID, "vended-ak"),
            (S3_SECRET_ACCESS_KEY, "vended-sk"),
        ];

        // 1. Default (`use_vended_credentials = true`): vended credentials take
        // priority over a matching global `storage` entry.
        let mut props = vended_pair.to_vec();
        props.extend([
            (CLIENT_REGION, "ap-southeast-1"),
            (S3_REGION, "us-east-1"),
            (S3_ENDPOINT, "http://127.0.0.1:9000"),
            (S3_SESSION_TOKEN, "vended-token"),
            (S3_PATH_STYLE_ACCESS, "TRUE"),
        ]);
        let (vended_s3, vended_oss) = extract_vended_credentials(&config(&props));
        assert!(vended_oss.is_none());
        let s3 = vended_s3.clone().unwrap();
        assert_eq!(s3.region.as_deref(), Some("ap-southeast-1"));
        assert_eq!(s3.endpoint.as_deref(), Some("http://127.0.0.1:9000"));
        assert_eq!(s3.access_key.as_deref(), Some("vended-ak"));
        assert_eq!(s3.secret_key.as_deref(), Some("vended-sk"));
        assert_eq!(s3.session_token.as_deref(), Some("vended-token"));
        assert!(s3.path_style_access);

        let manager = manager_for_s3("s3://bucket/", "eu-west-1", Some("cfg-ak"));
        let storage_with_vended = LakeletIcebergStorage::new(manager.clone(), vended_s3, None);
        let (vended_op, _) = storage_with_vended
            .resolve("s3://bucket/warehouse/meta.json")
            .unwrap();
        assert_eq!(
            storage_with_vended.vended_operators.lock().unwrap().len(),
            1
        );

        // 2. When `use_vended_credentials = false` (or no vended keys are returned),
        // resolution falls back to the global `StorageManager` scope match.
        let storage_without_vended = LakeletIcebergStorage::new(manager.clone(), None, None);
        let (cfg_op, _) = storage_without_vended
            .resolve("s3://bucket/warehouse/meta.json")
            .unwrap();
        assert!(
            storage_without_vended
                .vended_operators
                .lock()
                .unwrap()
                .is_empty()
        );
        assert!(!Arc::ptr_eq(&vended_op, &cfg_op));
        assert!(Arc::ptr_eq(
            &cfg_op,
            &manager
                .get_operator_for_location("s3://bucket/warehouse/meta.json")
                .unwrap(),
        ));

        // 3. Without `client.region`, `s3.region` is used.
        let mut props = vended_pair.to_vec();
        props.push((S3_REGION, "us-east-1"));
        let (vended_s3, _) = extract_vended_credentials(&config(&props));
        let s3 = vended_s3.unwrap();
        assert_eq!(s3.region.as_deref(), Some("us-east-1"));
        assert!(s3.session_token.is_none());
        assert!(!s3.path_style_access);

        // 4. Incomplete pairs or non-credential catalog properties are not vended.
        for props in [
            vec![
                (S3_ACCESS_KEY_ID, "vended-ak"),
                (S3_REGION, "us-east-1"),
                (CLIENT_REGION, "us-east-1"),
            ],
            vec![
                (S3_ACCESS_KEY_ID, "vended-ak"),
                (S3_SECRET_ACCESS_KEY, "   "),
            ],
            vec![
                ("token", "bearer-token"),
                ("header.X-Iceberg-Access-Delegation", "vended-credentials"),
                (S3_REGION, "us-east-1"),
            ],
        ] {
            let (vended_s3, vended_oss) = extract_vended_credentials(&config(&props));
            assert!(vended_s3.is_none(), "{props:?}");
            assert!(vended_oss.is_none(), "{props:?}");
        }

        // 5. The OSS pair is extracted independently of S3.
        let (vended_s3, vended_oss) = extract_vended_credentials(&config(&[
            (OSS_ACCESS_KEY_ID, "oss-ak"),
            (OSS_ACCESS_KEY_SECRET, "oss-sk"),
            (OSS_ENDPOINT, "https://oss-cn-hangzhou.aliyuncs.com"),
        ]));
        assert!(vended_s3.is_none());
        let oss = vended_oss.unwrap();
        assert_eq!(
            oss.endpoint.as_deref(),
            Some("https://oss-cn-hangzhou.aliyuncs.com")
        );
        assert_eq!(oss.access_key.as_deref(), Some("oss-ak"));
        assert_eq!(oss.secret_key.as_deref(), Some("oss-sk"));
        assert!(!oss.path_style_access);

        // 6. `IcebergStorageFactory` respects `use_vended_credentials = false`.
        let factory_disabled = IcebergStorageFactory::new(
            manager_for_s3("s3://bucket/", "eu-west-1", Some("cfg-ak")),
            false,
        );
        assert!(factory_disabled.build(&config(&vended_pair)).is_ok());
    }

    #[test]
    fn test_resolve_caches_operators_per_prefix_scope_and_authority() {
        let storage_manager = Arc::new(
            StorageManager::from_configs(&StorageConfigs::from([
                (
                    "team_a".to_string(),
                    LakeletStorageConfig::S3(S3Storage {
                        region: Some("us-east-1".to_string()),
                        access_key: Some("ak-a".to_string()),
                        secret_key: Some("sk-a".to_string()),
                        scopes: vec!["s3://shared/team-a/".to_string()],
                        ..Default::default()
                    }),
                ),
                (
                    "team_b".to_string(),
                    LakeletStorageConfig::S3(S3Storage {
                        region: Some("us-west-2".to_string()),
                        access_key: Some("ak-b".to_string()),
                        secret_key: Some("sk-b".to_string()),
                        scopes: vec!["s3://shared/team-b/".to_string()],
                        ..Default::default()
                    }),
                ),
            ]))
            .unwrap(),
        );

        let storage = LakeletIcebergStorage::new(storage_manager, None, None);
        let (op_a1, _) = storage
            .resolve("s3://shared/team-a/warehouse/metadata.json")
            .unwrap();
        let (op_a2, _) = storage
            .resolve("s3://shared/team-a/warehouse/other.json")
            .unwrap();
        let (op_b, _) = storage
            .resolve("s3://shared/team-b/warehouse/metadata.json")
            .unwrap();
        assert!(Arc::ptr_eq(&op_a1, &op_a2));
        assert!(!Arc::ptr_eq(&op_a2, &op_b));

        let hdfs_storage =
            LakeletIcebergStorage::new(Arc::new(StorageManager::default()), None, None);
        let (op1, path) = hdfs_storage
            .resolve("hdfs://namenode:8020/warehouse/db/t/metadata.json")
            .unwrap();
        assert_eq!(op1.info().scheme(), "hdfs-native");
        assert_eq!(path, "warehouse/db/t/metadata.json");

        let (op2, _) = hdfs_storage
            .resolve("hdfs://other:8020/warehouse/db/t/metadata.json")
            .unwrap();
        assert!(!Arc::ptr_eq(&op1, &op2));
    }

    #[test]
    fn test_resolve_unsupported_scheme_errors() {
        let storage = LakeletIcebergStorage::new(Arc::new(StorageManager::default()), None, None);
        let error = storage
            .resolve("gcs://bucket/warehouse/metadata.json")
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unexpected);
    }
}
