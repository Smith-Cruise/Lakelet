use crate::hdfs_storage;
use crate::oss_storage::OSSStorage;
use crate::s3_storage::S3Storage;
use datafusion::catalog::Session;
use datafusion::common::DataFusionError;
use datafusion::common::Result;
use datafusion::execution::object_store::{
    DefaultObjectStoreRegistry, ObjectStoreRegistry, ObjectStoreUrl,
};
use datafusion::object_store::ObjectStore;
use object_store_opendal::OpendalStore;
use opendal::Operator;
use opendal::layers::{RetryLayer, TimeoutLayer};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use url::Url;

pub const S3_SCHEMA: &str = "s3";
pub const S3A_SCHEMA: &str = "s3a";
pub const OSS_SCHEMA: &str = "oss";
pub const HDFS_SCHEMA: &str = "hdfs";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum StorageConfig {
    #[serde(rename = "s3")]
    S3(S3Storage),
    #[serde(rename = "oss")]
    Oss(OSSStorage),
}

pub type StorageConfigs = HashMap<String, StorageConfig>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageSchema {
    S3,
    Oss,
}

impl StorageSchema {
    fn as_str(self) -> &'static str {
        match self {
            Self::S3 => S3_SCHEMA,
            Self::Oss => OSS_SCHEMA,
        }
    }
}

/// Manages top-level object-store credentials and resolves them for locations
/// by exact bucket match first, then scheme-wide fallback (`s3://` / `oss://`).
///
/// Sub-bucket path prefixes are rejected at startup so every `(scheme, bucket)`
/// resolves to a single storage configuration across all table formats and
/// DataFusion's `ObjectStoreRegistry`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageManager {
    storage_configs: Vec<StorageConfig>,
    /// Maps canonical scope (`s3://`, `oss://`, `s3://<bucket>`, `oss://<bucket>`)
    /// to its index in `storage_configs`.
    scope_indices: HashMap<String, usize>,
    #[serde(skip)]
    cached_operators: Arc<Mutex<HashMap<String, Arc<Operator>>>>,
}

impl StorageManager {
    pub fn from_configs(configs: &StorageConfigs) -> Result<Self> {
        let mut sorted: Vec<(&String, &StorageConfig)> = configs.iter().collect();
        sorted.sort_by_key(|(left, _)| *left);

        let mut seen_scopes: HashMap<String, (&str, &str)> = HashMap::new();
        let mut storage_configs = Vec::with_capacity(sorted.len());
        let mut scope_indices = HashMap::new();

        for (storage_idx, (name, config)) in sorted.into_iter().enumerate() {
            if name.trim().is_empty() {
                return Err(DataFusionError::Configuration(
                    "storage name must not be empty".to_string(),
                ));
            }

            let (backend, scopes) = match config {
                StorageConfig::S3(s3) => (StorageSchema::S3, &s3.scopes),
                StorageConfig::Oss(oss) => (StorageSchema::Oss, &oss.scopes),
            };

            if scopes.is_empty() {
                return Err(DataFusionError::Configuration(format!(
                    "storage '{name}' must specify at least one scope"
                )));
            }

            for scope in scopes {
                let canonical_scope = parse_canonical_scope(name, backend, scope)?;
                if let Some((prev_name, prev_scope)) =
                    seen_scopes.insert(canonical_scope.clone(), (name.as_str(), scope.as_str()))
                {
                    let msg = if prev_name == name {
                        format!(
                            "duplicate storage scope '{scope}' (conflicts with '{prev_scope}') in storage '{name}'"
                        )
                    } else {
                        format!(
                            "duplicate storage scope '{scope}' in storage '{name}' conflicts with '{prev_scope}' in storage '{prev_name}'"
                        )
                    };
                    return Err(DataFusionError::Configuration(msg));
                }

                scope_indices.insert(canonical_scope, storage_idx);
            }

            storage_configs.push(config.clone());
        }

        Ok(Self {
            storage_configs,
            scope_indices,
            cached_operators: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn resolve_storage(&self, backend: StorageSchema, bucket: &str) -> Option<&StorageConfig> {
        let bucket_key = format!("{}://{bucket}", backend.as_str());
        let scheme_key = format!("{}://", backend.as_str());
        let idx = self
            .scope_indices
            .get(&bucket_key)
            .or_else(|| self.scope_indices.get(&scheme_key))
            .copied()?;
        Some(&self.storage_configs[idx])
    }

    /// Get (or build and cache) an OpenDAL operator rooted at the storage's top
    /// level (bucket root for s3/oss, `/` for hdfs) for `location`.
    ///
    /// When no configured scope matches `location`, an all-default backend
    /// config leaves credentials to OpenDAL's own chain (environment
    /// variables, shared profile, instance metadata).
    pub fn get_operator_for_location(&self, location: &str) -> Result<Arc<Operator>> {
        let (scheme, authority) = parse_location_schema_authority(location)?;
        let (backend_scheme, backend) = match scheme.as_str() {
            S3_SCHEMA | S3A_SCHEMA => (S3_SCHEMA, Some(StorageSchema::S3)),
            OSS_SCHEMA => (OSS_SCHEMA, Some(StorageSchema::Oss)),
            HDFS_SCHEMA => (HDFS_SCHEMA, None),
            _ => {
                return Err(DataFusionError::NotImplemented(format!(
                    "unsupported storage scheme: {scheme}"
                )));
            }
        };

        let cache_key = format!("{backend_scheme}://{authority}");
        if let Some(op) = self
            .cached_operators
            .lock()
            .unwrap()
            .get(&cache_key)
            .cloned()
        {
            return Ok(op);
        }

        let matched = backend.and_then(|b| self.resolve_storage(b, &authority));
        let operator = match matched {
            Some(StorageConfig::S3(s3_storage)) => s3_storage.build_operator(&authority),
            Some(StorageConfig::Oss(oss_storage)) => oss_storage.build_operator(&authority),
            None => match backend_scheme {
                S3_SCHEMA => S3Storage::default().build_operator(&authority),
                OSS_SCHEMA => OSSStorage::default().build_operator(&authority),
                HDFS_SCHEMA => hdfs_storage::build_operator(&authority),
                _ => unreachable!(),
            },
        };
        // Callers only know the table location, so name the storage this
        // operator was meant to serve; OpenDAL's own message (a missing
        // region, an empty endpoint) is kept as the cause.
        let operator = Arc::new(operator.map_err(|error| {
            error.context(format!(
                "failed to build storage for {scheme}://{authority}"
            ))
        })?);

        let mut cached_operators = self.cached_operators.lock().unwrap();
        Ok(Arc::clone(
            cached_operators.entry(cache_key).or_insert(operator),
        ))
    }

    /// Build a root-level `ObjectStore` for DataFusion's registry (and
    /// Delta's storage backend) on top of the unified OpenDAL operator.
    pub fn build_root_object_store_for_location(
        &self,
        location: &str,
    ) -> Result<Arc<dyn ObjectStore>> {
        let operator = self.get_operator_for_location(location)?;
        Ok(Arc::new(OpendalStore::new((*operator).clone())))
    }

    /// Register (or reuse) an `ObjectStore` in `session`'s `RuntimeEnv` under
    /// the location's native `{scheme}://{authority}` URL.
    pub fn register_object_store_for_location(
        &self,
        location: &str,
        session: &dyn Session,
    ) -> Result<(ObjectStoreUrl, Arc<dyn ObjectStore>)> {
        let (scheme, authority) = parse_location_schema_authority(location)?;
        let store_url = ObjectStoreUrl::parse(format!("{scheme}://{authority}"))?;

        if let Ok(existing) = session.runtime_env().object_store(&store_url) {
            return Ok((store_url, existing));
        }

        let store = self.build_root_object_store_for_location(location)?;
        session
            .runtime_env()
            .register_object_store(store_url.as_ref(), Arc::clone(&store));
        Ok((store_url, store))
    }

    pub fn build_paimon_file_io_properties_for_location(
        &self,
        location: &str,
    ) -> HashMap<String, String> {
        let mut map = HashMap::new();
        let Ok(parsed_url) = Url::parse(location) else {
            return map;
        };
        let backend = match parsed_url.scheme() {
            S3_SCHEMA | S3A_SCHEMA => StorageSchema::S3,
            OSS_SCHEMA => StorageSchema::Oss,
            _ => return map,
        };
        let authority = parsed_url.authority();
        if authority.is_empty() {
            return map;
        }

        match self.resolve_storage(backend, authority) {
            Some(StorageConfig::S3(s3_storage)) => {
                if let Some(region) = &s3_storage.region {
                    map.insert("s3.region".to_string(), region.clone());
                } else {
                    map.insert("s3.region".to_string(), "us-east-1".to_string());
                }
                if let Some(endpoint) = &s3_storage.endpoint {
                    map.insert("s3.endpoint".to_string(), endpoint.clone());
                }
                if let Some(access_key) = &s3_storage.access_key {
                    map.insert("s3.access-key".to_string(), access_key.clone());
                }
                if let Some(secret_key) = &s3_storage.secret_key {
                    map.insert("s3.secret-key".to_string(), secret_key.clone());
                }
                if let Some(session_token) = &s3_storage.session_token {
                    map.insert("s3.session-token".to_string(), session_token.clone());
                }
                map.insert(
                    "s3.path-style-access".to_string(),
                    s3_storage.path_style_access.to_string(),
                );
            }
            Some(StorageConfig::Oss(oss_storage)) => {
                if let Some(endpoint) = &oss_storage.endpoint {
                    map.insert("fs.oss.endpoint".to_string(), endpoint.clone());
                }
                if let Some(access_key) = &oss_storage.access_key {
                    map.insert("fs.oss.accessKeyId".to_string(), access_key.clone());
                }
                if let Some(secret_key) = &oss_storage.secret_key {
                    map.insert("fs.oss.accessKeySecret".to_string(), secret_key.clone());
                }
            }
            None => {}
        }
        map
    }
}

/// [`ObjectStoreRegistry`] backed by [`StorageManager`] for remote schemes
/// (`s3://`, `s3a://`, `oss://`, `hdfs://`) and [`DefaultObjectStoreRegistry`]
/// for local filesystem (`file://`) and explicitly registered stores.
#[derive(Debug)]
pub struct LakeletObjectStoreRegistry {
    inner: DefaultObjectStoreRegistry,
    storage_manager: Arc<StorageManager>,
}

impl LakeletObjectStoreRegistry {
    pub fn new(storage_manager: Arc<StorageManager>) -> Self {
        Self {
            inner: DefaultObjectStoreRegistry::new(),
            storage_manager,
        }
    }
}

impl ObjectStoreRegistry for LakeletObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.inner.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.inner.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        if url.scheme() == "file" {
            // for file://, don't need to pass StorageManager
            return self.inner.get_store(url);
        }
        if let Ok(store) = self.inner.get_store(url) {
            return Ok(store);
        }
        if url.authority().is_empty() {
            return Err(DataFusionError::Plan(format!(
                "Storage URL '{url}' is missing a bucket or host"
            )));
        }
        let store = self
            .storage_manager
            .build_root_object_store_for_location(url.as_str())?;
        self.inner.register_store(url, Arc::clone(&store));
        Ok(store)
    }
}

fn parse_canonical_scope(name: &str, backend: StorageSchema, scope: &str) -> Result<String> {
    let rest = match backend {
        StorageSchema::S3 => scope
            .strip_prefix("s3://")
            .or_else(|| scope.strip_prefix("s3a://"))
            .ok_or_else(|| {
                DataFusionError::Configuration(format!(
                    "invalid scope '{scope}' in s3 storage '{name}': scope must start with 's3://' or 's3a://'"
                ))
            })?,
        StorageSchema::Oss => scope.strip_prefix("oss://").ok_or_else(|| {
            DataFusionError::Configuration(format!(
                "invalid scope '{scope}' in oss storage '{name}': scope must start with 'oss://'"
            ))
        })?,
    };

    if rest.contains('?') || rest.contains('#') {
        return Err(DataFusionError::Configuration(format!(
            "invalid scope '{scope}' in storage '{name}': query and fragment are not allowed"
        )));
    }

    if rest.is_empty() {
        return Ok(format!("{}://", backend.as_str()));
    }

    let bucket = rest.strip_suffix('/').unwrap_or(rest);
    if bucket.is_empty() {
        return Err(DataFusionError::Configuration(format!(
            "invalid scope '{scope}' in storage '{name}': bucket name must not be empty"
        )));
    }

    if bucket.contains('/') {
        return Err(DataFusionError::Configuration(format!(
            "invalid scope '{scope}' in storage '{name}': sub-bucket path prefixes are not supported; specify a scheme or bucket root"
        )));
    }

    let parsed = Url::parse(&format!("s3://{bucket}")).map_err(|e| {
        DataFusionError::Configuration(format!("invalid scope '{scope}' in storage '{name}': {e}"))
    })?;
    if parsed.host_str() != Some(bucket)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.port().is_some()
        || !(parsed.path().is_empty() || parsed.path() == "/")
    {
        return Err(DataFusionError::Configuration(format!(
            "invalid scope '{scope}' in storage '{name}': expected a plain bucket name without credentials, port, or path"
        )));
    }

    Ok(format!("{}://{bucket}", backend.as_str()))
}

pub(crate) fn build_layered_operator<C: opendal::Configurator>(cfg: C) -> Result<Operator> {
    // TimeoutLayer must sit inside RetryLayer so each retry attempt gets an
    // independent timeout; a hung request would otherwise never be retried.
    // RetryLayer is what turns transient HTTP failures (e.g. a stale pooled
    // connection closed by the server) into silent retries instead of query
    // errors.
    Ok(Operator::from_config(cfg)
        .map_err(|err| DataFusionError::External(Box::new(err)))?
        .layer(TimeoutLayer::new())
        .layer(RetryLayer::new()))
}

pub fn parse_location_schema_authority(path: &str) -> Result<(String, String)> {
    let parsed_url = Url::parse(path).map_err(|e| DataFusionError::External(e.into()))?;
    let url_schema = parsed_url.scheme();
    // Use the full authority (host:port) so HDFS NameNode ports are preserved.
    // For s3/oss locations without a port, this is identical to the host.
    let authority = parsed_url.authority();
    if authority.is_empty() {
        return Err(DataFusionError::Internal(
            "failed to parse authority".into(),
        ));
    }
    Ok((url_schema.to_string(), authority.to_string()))
}

#[cfg(test)]
mod tests {
    use crate::storage::*;
    use datafusion::object_store::memory::InMemory;
    use datafusion::prelude::SessionContext;

    const S3_YAML: &str = r#"
local_s3:
  type: s3
  scopes:
    - "s3://bucket/"
  endpoint: "http://127.0.0.1:9000"
  region: "cn-north-1"
  access-key: "ak"
  secret-key: "sk"
  session-token: "token"
  path-style-access: true
"#;

    const OSS_YAML: &str = r#"
hangzhou_oss:
  type: oss
  scopes:
    - "oss://bucket/"
  endpoint: "https://oss-cn-hangzhou.aliyuncs.com"
  access-key: "ak"
  secret-key: "sk"
"#;

    fn parse_manager(yaml: &str) -> StorageManager {
        let configs: StorageConfigs = serde_saphyr::from_str(yaml).unwrap();
        StorageManager::from_configs(&configs).unwrap()
    }

    #[test]
    fn test_get_operator_s3() {
        let manager = parse_manager(S3_YAML);
        // Both s3:// and s3a:// locations match an S3 bucket scope and share one operator.
        let s3_op = manager
            .get_operator_for_location("s3://bucket/table")
            .unwrap();
        let s3a_op = manager
            .get_operator_for_location("s3a://bucket/table")
            .unwrap();
        assert_eq!(s3_op.info().name(), "bucket");
        assert_eq!(s3_op.info().scheme(), "s3");
        assert!(Arc::ptr_eq(&s3_op, &s3a_op));
    }

    #[test]
    fn test_get_operator_oss() {
        let manager = parse_manager(OSS_YAML);
        let op = manager
            .get_operator_for_location("oss://bucket/table")
            .unwrap();
        assert_eq!(op.info().name(), "bucket");
        assert_eq!(op.info().scheme(), "oss");
    }

    #[test]
    fn test_get_operator_hdfs_needs_no_config() {
        let op = StorageManager::default()
            .get_operator_for_location("hdfs://namenode:8020/user/hive/warehouse")
            .unwrap();
        assert_eq!(op.info().scheme(), "hdfs-native");
    }

    #[test]
    fn test_get_operator_unsupported_scheme_errors() {
        let manager = parse_manager(S3_YAML);
        let err = manager
            .get_operator_for_location("gcs://bucket/table")
            .unwrap_err();
        assert!(err.to_string().contains("unsupported storage scheme: gcs"));
    }

    #[test]
    fn test_build_root_object_store() {
        let manager = parse_manager(S3_YAML);
        assert!(
            manager
                .build_root_object_store_for_location("s3://bucket/table")
                .is_ok()
        );
        assert!(
            manager
                .build_root_object_store_for_location("gcs://bucket/table")
                .is_err()
        );
    }

    #[test]
    fn test_parse_storage_configs_and_defaults() {
        let configs: StorageConfigs = serde_saphyr::from_str(
            r#"
full_s3:
  type: s3
  scopes:
    - "s3://bucket-a/"
  region: "us-east-1"
  endpoint: "http://127.0.0.1:9000"
  access-key: "s3-ak"
  secret-key: "s3-sk"
  session-token: "s3-token"
  path-style-access: true
minimal_s3:
  type: s3
  scopes:
    - "s3://bucket-b"
full_oss:
  type: oss
  scopes:
    - "oss://oss-a/"
  endpoint: "https://oss-cn-hangzhou.aliyuncs.com"
  access-key: "oss-ak"
  secret-key: "oss-sk"
  path-style-access: true
minimal_oss:
  type: oss
  scopes:
    - "oss://oss-b"
"#,
        )
        .unwrap();

        let manager = StorageManager::from_configs(&configs).unwrap();
        let Some(StorageConfig::S3(full_s3)) =
            manager.resolve_storage(StorageSchema::S3, "bucket-a")
        else {
            panic!("expected S3 storage for bucket-a");
        };
        assert_eq!(full_s3.region.as_deref(), Some("us-east-1"));
        assert_eq!(full_s3.endpoint.as_deref(), Some("http://127.0.0.1:9000"));
        assert_eq!(full_s3.access_key.as_deref(), Some("s3-ak"));
        assert_eq!(full_s3.secret_key.as_deref(), Some("s3-sk"));
        assert_eq!(full_s3.session_token.as_deref(), Some("s3-token"));
        assert!(full_s3.path_style_access);

        let Some(StorageConfig::S3(minimal_s3)) =
            manager.resolve_storage(StorageSchema::S3, "bucket-b")
        else {
            panic!("expected S3 storage for bucket-b");
        };
        assert!(minimal_s3.region.is_none());
        assert!(minimal_s3.endpoint.is_none());
        assert!(minimal_s3.access_key.is_none());
        assert!(minimal_s3.secret_key.is_none());
        assert!(minimal_s3.session_token.is_none());
        assert!(!minimal_s3.path_style_access);

        let Some(StorageConfig::Oss(full_oss)) =
            manager.resolve_storage(StorageSchema::Oss, "oss-a")
        else {
            panic!("expected OSS storage for oss-a");
        };
        assert_eq!(
            full_oss.endpoint.as_deref(),
            Some("https://oss-cn-hangzhou.aliyuncs.com")
        );
        assert_eq!(full_oss.access_key.as_deref(), Some("oss-ak"));
        assert_eq!(full_oss.secret_key.as_deref(), Some("oss-sk"));
        assert!(full_oss.path_style_access);

        let Some(StorageConfig::Oss(minimal_oss)) =
            manager.resolve_storage(StorageSchema::Oss, "oss-b")
        else {
            panic!("expected OSS storage for oss-b");
        };
        assert!(minimal_oss.endpoint.is_none());
        assert!(minimal_oss.access_key.is_none());
        assert!(minimal_oss.secret_key.is_none());
        assert!(!minimal_oss.path_style_access);
    }

    #[test]
    fn test_storage_config_validation_errors() {
        // Missing scopes, scalar scopes, and unknown fields fail deserialization.
        for bad_yaml in [
            "s3_no_scope:\n  type: s3\n  region: us-east-1\n",
            "s3_scalar_scope:\n  type: s3\n  scopes: s3://bucket/\n",
            "s3_unknown:\n  type: s3\n  scopes: [s3://bucket/]\n  bogus: 1\n",
            "oss_unknown:\n  type: oss\n  scopes: [oss://bucket/]\n  region: us-east-1\n",
            "dup_key:\n  type: s3\n  scopes: [s3://a/]\ndup_key:\n  type: s3\n  scopes: [s3://b/]\n",
        ] {
            assert!(
                serde_saphyr::from_str::<StorageConfigs>(bad_yaml).is_err(),
                "{bad_yaml}"
            );
        }

        // Empty name, empty scopes, scheme mismatch, sub-bucket paths, invalid
        // authorities, and duplicate canonical scopes fail validation.
        for (yaml, expected) in [
            (
                "\"   \":\n  type: s3\n  scopes: [\"s3://bucket/\"]\n",
                "must not be empty",
            ),
            (
                "empty_scope:\n  type: s3\n  scopes: []\n",
                "must specify at least one scope",
            ),
            (
                "wrong_s3_scheme:\n  type: s3\n  scopes: [\"oss://bucket/\"]\n",
                "scope must start with 's3://' or 's3a://'",
            ),
            (
                "uppercase_s3_scheme:\n  type: s3\n  scopes: [\"S3://bucket/\"]\n",
                "scope must start with 's3://' or 's3a://'",
            ),
            (
                "wrong_oss_scheme:\n  type: oss\n  scopes: [\"s3://bucket/\"]\n",
                "scope must start with 'oss://'",
            ),
            (
                "empty_bucket:\n  type: s3\n  scopes: [\"s3:///\"]\n",
                "bucket name must not be empty",
            ),
            (
                "sub_bucket_s3:\n  type: s3\n  scopes: [\"s3://bucket/dir/\"]\n",
                "sub-bucket path prefixes are not supported",
            ),
            (
                "sub_bucket_no_slash:\n  type: s3\n  scopes: [\"s3://bucket/dir\"]\n",
                "sub-bucket path prefixes are not supported",
            ),
            (
                "sub_bucket_oss:\n  type: oss\n  scopes: [\"oss://bucket/dir/\"]\n",
                "sub-bucket path prefixes are not supported",
            ),
            (
                "with_query:\n  type: s3\n  scopes: [\"s3://bucket?x=1\"]\n",
                "query and fragment are not allowed",
            ),
            (
                "with_fragment:\n  type: s3\n  scopes: [\"s3://bucket#frag\"]\n",
                "query and fragment are not allowed",
            ),
            (
                "with_port:\n  type: s3\n  scopes: [\"s3://bucket:9000\"]\n",
                "expected a plain bucket name",
            ),
            (
                "with_userinfo:\n  type: s3\n  scopes: [\"s3://user@bucket\"]\n",
                "expected a plain bucket name",
            ),
            (
                "dup_slash:\n  type: s3\n  scopes: [\"s3://bucket\", \"s3://bucket/\"]\n",
                "duplicate storage scope",
            ),
            (
                "dup_alias:\n  type: s3\n  scopes: [\"s3://bucket/\", \"s3a://bucket\"]\n",
                "duplicate storage scope",
            ),
            (
                "a:\n  type: s3\n  scopes: [\"s3://\"]\nb:\n  type: s3\n  scopes: [\"s3a://\"]\n",
                "duplicate storage scope",
            ),
            (
                "a:\n  type: s3\n  scopes: [\"s3://bucket/\"]\nb:\n  type: s3\n  scopes: [\"s3://bucket\"]\n",
                "duplicate storage scope",
            ),
            (
                "a:\n  type: s3\n  scopes: [\"s3://bucket\"]\nb:\n  type: s3\n  scopes: [\"s3a://bucket\"]\n",
                "duplicate storage scope 's3a://bucket' in storage 'b' conflicts with 's3://bucket' in storage 'a'",
            ),
        ] {
            let configs: StorageConfigs = serde_saphyr::from_str(yaml).unwrap();
            let err = StorageManager::from_configs(&configs)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(expected),
                "expected `{expected}` for `{yaml}`, got `{err}`"
            );
        }
    }

    #[test]
    fn test_bucket_and_scheme_scope_matching() {
        let manager = parse_manager(
            r#"
fallback:
  type: s3
  scopes:
    - "s3://"
  access-key: "fallback-ak"
lake_bucket:
  type: s3
  scopes:
    - "s3://lake/"
  access-key: "lake-ak"
upper_bucket:
  type: s3
  scopes:
    - "s3://Lake"
  access-key: "upper-ak"
"#,
        );

        let key_for = |location: &str| {
            let (scheme, authority) = parse_location_schema_authority(location).unwrap();
            let backend = match scheme.as_str() {
                S3_SCHEMA | S3A_SCHEMA => StorageSchema::S3,
                OSS_SCHEMA => StorageSchema::Oss,
                _ => return None,
            };
            match manager.resolve_storage(backend, &authority) {
                Some(StorageConfig::S3(s3)) => s3.access_key.as_deref(),
                _ => None,
            }
        };

        assert_eq!(key_for("s3://other/file.parquet"), Some("fallback-ak"));
        assert_eq!(key_for("s3a://other/file.parquet"), Some("fallback-ak"));
        assert_eq!(key_for("s3://lake/file.parquet"), Some("lake-ak"));
        assert_eq!(key_for("s3://lake"), Some("lake-ak"));
        assert_eq!(key_for("s3a://lake/dir/file.parquet"), Some("lake-ak"));
        // Bucket matching is case-sensitive and respects bucket boundaries.
        assert_eq!(key_for("s3://Lake/file.parquet"), Some("upper-ak"));
        assert_eq!(key_for("s3://lake-2/file.parquet"), Some("fallback-ak"));
    }

    #[test]
    fn test_storage_manager_serde_round_trip() {
        let manager = parse_manager(S3_YAML);
        let serialized = serde_saphyr::to_string(&manager).unwrap();
        let restored: StorageManager = serde_saphyr::from_str(&serialized).unwrap();
        let Some(StorageConfig::S3(s3)) = restored.resolve_storage(StorageSchema::S3, "bucket")
        else {
            panic!("expected S3 storage");
        };
        assert_eq!(s3.access_key.as_deref(), Some("ak"));
    }

    #[test]
    fn test_build_paimon_file_io_properties_for_location() {
        let manager = parse_manager(
            r#"
local_s3:
  type: s3
  scopes:
    - "s3://bucket/"
  endpoint: "http://127.0.0.1:9000"
  region: "us-east-1"
  access-key: "admin"
  secret-key: "password"
  session-token: "s3-session-token"
  path-style-access: true
hangzhou_oss:
  type: oss
  scopes:
    - "oss://oss-bucket/"
  endpoint: "https://oss.example.com"
  access-key: "oss-ak"
  secret-key: "oss-sk"
"#,
        );

        let s3_props = manager.build_paimon_file_io_properties_for_location("s3://bucket/wh");
        assert_eq!(s3_props["s3.endpoint"], "http://127.0.0.1:9000");
        assert_eq!(s3_props["s3.region"], "us-east-1");
        assert_eq!(s3_props["s3.access-key"], "admin");
        assert_eq!(s3_props["s3.secret-key"], "password");
        assert_eq!(s3_props["s3.session-token"], "s3-session-token");
        assert_eq!(s3_props["s3.path-style-access"], "true");
        assert!(!s3_props.contains_key("fs.oss.endpoint"));

        let s3a_props = manager.build_paimon_file_io_properties_for_location("s3a://bucket/wh");
        assert_eq!(s3a_props, s3_props);

        let oss_props = manager.build_paimon_file_io_properties_for_location("oss://oss-bucket/wh");
        assert_eq!(oss_props["fs.oss.endpoint"], "https://oss.example.com");
        assert_eq!(oss_props["fs.oss.accessKeyId"], "oss-ak");
        assert_eq!(oss_props["fs.oss.accessKeySecret"], "oss-sk");
        assert!(!oss_props.contains_key("s3.endpoint"));

        assert!(
            manager
                .build_paimon_file_io_properties_for_location("/tmp/local-warehouse")
                .is_empty()
        );
        assert!(
            manager
                .build_paimon_file_io_properties_for_location("file:///tmp/local-warehouse")
                .is_empty()
        );
    }

    #[test]
    fn test_parse_location_schema_authority() {
        let (schema, bucket) =
            parse_location_schema_authority("s3://bucket/tests/testdata/schema.json").unwrap();
        assert_eq!("s3", schema);
        assert_eq!("bucket", bucket);

        let (schema, bucket) =
            parse_location_schema_authority("hdfs://namenode:8020/user/hive/warehouse/db/t")
                .unwrap();
        assert_eq!("hdfs", schema);
        assert_eq!("namenode:8020", bucket);
    }

    #[test]
    fn test_register_object_store_per_bucket_and_fallback() {
        let manager = parse_manager(
            r#"
bucket_a:
  type: s3
  scopes:
    - "s3://bucket-a/"
  region: "us-east-1"
  endpoint: "http://127.0.0.1:9000"
  access-key: "ak-a"
  secret-key: "sk-a"
bucket_b:
  type: s3
  scopes:
    - "s3://bucket-b"
  region: "us-west-2"
  endpoint: "http://127.0.0.1:9001"
  access-key: "ak-b"
  secret-key: "sk-b"
"#,
        );
        let ctx = SessionContext::new();

        // Native scheme://bucket URLs are registered directly in RuntimeEnv.
        let (url_a, store_a) = manager
            .register_object_store_for_location("s3://bucket-a/t1", &ctx.state())
            .unwrap();
        let (url_b, store_b) = manager
            .register_object_store_for_location("s3://bucket-b/t2", &ctx.state())
            .unwrap();
        assert_eq!(url_a.as_str(), "s3://bucket-a/");
        assert_eq!(url_b.as_str(), "s3://bucket-b/");
        assert!(!Arc::ptr_eq(&store_a, &store_b));

        // Repeated calls reuse the already registered store.
        let (url_a_again, store_a_again) = manager
            .register_object_store_for_location("s3://bucket-a/t3", &ctx.state())
            .unwrap();
        assert_eq!(url_a.as_str(), url_a_again.as_str());
        assert!(Arc::ptr_eq(&store_a, &store_a_again));

        // Pre-registered stores (e.g. InMemory test mocks) are reused directly.
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        ctx.runtime_env()
            .register_object_store(&Url::parse("s3://warehouse").unwrap(), Arc::clone(&mem));
        let (mem_url, resolved_mem) = manager
            .register_object_store_for_location("s3://warehouse/db/t", &ctx.state())
            .unwrap();
        assert_eq!(mem_url.as_str(), "s3://warehouse/");
        assert!(Arc::ptr_eq(&mem, &resolved_mem));

        // HDFS needs no storage config.
        let (hdfs_url, _) = StorageManager::default()
            .register_object_store_for_location(
                "hdfs://namenode:8020/user/hive/warehouse/db/t",
                &ctx.state(),
            )
            .unwrap();
        assert_eq!(hdfs_url.as_str(), "hdfs://namenode:8020/");
    }

    #[test]
    fn test_get_operator_caches_per_bucket_and_authority() {
        let manager = parse_manager(
            r#"
bucket_a:
  type: s3
  scopes:
    - "s3://bucket-a/"
  region: "us-east-1"
  endpoint: "http://127.0.0.1:9000"
  access-key: "ak-a"
  secret-key: "sk-a"
bucket_b:
  type: s3
  scopes:
    - "s3://bucket-b/"
  region: "us-west-2"
  endpoint: "http://127.0.0.1:9001"
  access-key: "ak-b"
  secret-key: "sk-b"
"#,
        );

        let op_a1 = manager
            .get_operator_for_location("s3://bucket-a/t1")
            .unwrap();
        let op_a2 = manager
            .get_operator_for_location("s3://bucket-a/t2")
            .unwrap();
        let op_a_s3a = manager
            .get_operator_for_location("s3a://bucket-a/t1")
            .unwrap();
        let op_b = manager
            .get_operator_for_location("s3://bucket-b/t1")
            .unwrap();

        assert!(Arc::ptr_eq(&op_a1, &op_a2));
        assert!(Arc::ptr_eq(&op_a1, &op_a_s3a));
        assert!(!Arc::ptr_eq(&op_a1, &op_b));

        let hdfs1 = manager
            .get_operator_for_location("hdfs://nn1:8020/a")
            .unwrap();
        let hdfs2 = manager
            .get_operator_for_location("hdfs://nn1:8020/b")
            .unwrap();
        let hdfs3 = manager
            .get_operator_for_location("hdfs://nn2:8020/a")
            .unwrap();
        assert!(Arc::ptr_eq(&hdfs1, &hdfs2));
        assert!(!Arc::ptr_eq(&hdfs1, &hdfs3));
    }

    #[test]
    fn test_lakelet_object_store_registry() {
        let manager = Arc::new(parse_manager(S3_YAML));
        let registry = LakeletObjectStoreRegistry::new(manager);

        // Local filesystem is available out of the box.
        assert!(
            registry
                .get_store(&Url::parse("file:///tmp").unwrap())
                .is_ok()
        );

        // Remote locations build lazily via StorageManager and cache in the registry.
        let s3_url = Url::parse("s3://bucket/").unwrap();
        let s3_first = registry.get_store(&s3_url).unwrap();
        let s3_second = registry.get_store(&s3_url).unwrap();
        assert!(Arc::ptr_eq(&s3_first, &s3_second));

        // Explicitly registered stores take precedence over StorageManager.
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let custom_url = Url::parse("s3://in-memory/").unwrap();
        registry.register_store(&custom_url, Arc::clone(&mem));
        let resolved = registry.get_store(&custom_url).unwrap();
        assert!(Arc::ptr_eq(&mem, &resolved));

        // Local file URLs are handled solely by DefaultObjectStoreRegistry and
        // never fall through to StorageManager (so a non-empty host does not
        // report `unsupported storage scheme: file`).
        let file_with_host = registry
            .get_store(&Url::parse("file://data/users.parquet").unwrap())
            .unwrap_err();
        assert!(!matches!(
            file_with_host,
            DataFusionError::NotImplemented(_)
        ));
        assert!(
            file_with_host
                .to_string()
                .contains("No suitable object store found")
        );

        // Missing authority reports a Plan error rather than an Internal error.
        let missing_auth = registry
            .get_store(&Url::parse("s3:///no-bucket").unwrap())
            .unwrap_err();
        assert!(matches!(missing_auth, DataFusionError::Plan(_)));

        // Unsupported schemes report NotImplemented.
        let unsupported = registry
            .get_store(&Url::parse("gcs://bucket/").unwrap())
            .unwrap_err();
        assert!(matches!(unsupported, DataFusionError::NotImplemented(_)));
    }
}
