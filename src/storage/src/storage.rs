use crate::hdfs_storage;
use crate::oss_storage::OSSStorage;
use crate::s3_storage::S3Storage;
use datafusion::catalog::Session;
use datafusion::common::DataFusionError;
use datafusion::common::Result;
use datafusion::execution::object_store::ObjectStoreUrl;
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

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ScopeEntry {
    storage_idx: usize,
    prefix_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OperatorCacheKey {
    // maybe no StorageConfig, like hdfs://
    storage_idx: Option<usize>,
    prefix_path: String,
}

/// Manages top-level object-store credentials and resolves them for locations
/// via case-sensitive literal longest-prefix matching on configured `scopes`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageManager {
    storage_configs: Vec<StorageConfig>,
    scope_entries: Vec<ScopeEntry>,
    #[serde(skip)]
    cached_operators: Arc<Mutex<HashMap<OperatorCacheKey, Arc<Operator>>>>,
}

impl StorageManager {
    pub fn from_configs(configs: &StorageConfigs) -> Result<Self> {
        let mut sorted: Vec<(&String, &StorageConfig)> = configs.iter().collect();
        sorted.sort_by_key(|(left, _)| *left);

        let mut seen_scopes: HashMap<&str, &str> = HashMap::new();
        let mut storage_configs = Vec::with_capacity(sorted.len());
        let mut scope_entries = Vec::new();

        for (storage_idx, (name, config)) in sorted.into_iter().enumerate() {
            if name.trim().is_empty() {
                return Err(DataFusionError::Configuration(
                    "storage name must not be empty".to_string(),
                ));
            }

            let scopes = match config {
                StorageConfig::S3(s3) => &s3.scopes,
                StorageConfig::Oss(oss) => &oss.scopes,
            };

            if scopes.is_empty() {
                return Err(DataFusionError::Configuration(format!(
                    "storage '{name}' must specify at least one scope"
                )));
            }

            for scope in scopes {
                match config {
                    StorageConfig::S3(_) => {
                        if !scope.starts_with("s3://") && !scope.starts_with("s3a://") {
                            return Err(DataFusionError::Configuration(format!(
                                "invalid scope '{scope}' in s3 storage '{name}': scope must start with 's3://' or 's3a://'"
                            )));
                        }
                    }
                    StorageConfig::Oss(_) => {
                        if !scope.starts_with("oss://") {
                            return Err(DataFusionError::Configuration(format!(
                                "invalid scope '{scope}' in oss storage '{name}': scope must start with 'oss://'"
                            )));
                        }
                    }
                }

                if let Some(prev_name) = seen_scopes.insert(scope.as_str(), name.as_str()) {
                    return Err(DataFusionError::Configuration(format!(
                        "duplicate storage scope '{scope}' in storage '{prev_name}' and '{name}'"
                    )));
                }

                scope_entries.push(ScopeEntry {
                    storage_idx,
                    prefix_path: scope.clone(),
                });
            }

            storage_configs.push(config.clone());
        }

        Ok(Self {
            storage_configs,
            scope_entries,
            cached_operators: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn resolve_storage(&self, location: &str) -> Option<(usize, &StorageConfig)> {
        self.scope_entries
            .iter()
            .filter(|entry| location.starts_with(&entry.prefix_path))
            .max_by_key(|entry| entry.prefix_path.len())
            .map(|entry| (entry.storage_idx, &self.storage_configs[entry.storage_idx]))
    }

    /// Get (or build and cache) an OpenDAL operator rooted at the storage's top
    /// level (bucket root for s3/oss, `/` for hdfs) for `location`.
    ///
    /// When no configured scope matches `location`, an all-default backend
    /// config leaves credentials to OpenDAL's own chain (environment
    /// variables, shared profile, instance metadata).
    pub fn get_operator_for_location(&self, location: &str) -> Result<Arc<Operator>> {
        let (scheme, authority) = parse_location_schema_authority(location)?;
        let backend_scheme = match scheme.as_str() {
            S3_SCHEMA | S3A_SCHEMA => S3_SCHEMA,
            OSS_SCHEMA => OSS_SCHEMA,
            HDFS_SCHEMA => HDFS_SCHEMA,
            _ => {
                return Err(DataFusionError::NotImplemented(format!(
                    "unsupported storage scheme: {scheme}"
                )));
            }
        };

        let matched_storage_config = self.resolve_storage(location);
        let cache_key = OperatorCacheKey {
            storage_idx: matched_storage_config.map(|(idx, _)| idx),
            prefix_path: format!("{backend_scheme}://{authority}"),
        };
        if let Some(op) = self
            .cached_operators
            .lock()
            .unwrap()
            .get(&cache_key)
            .cloned()
        {
            return Ok(op);
        }

        let operator = match matched_storage_config.map(|(_, cfg)| cfg) {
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

    /// Register (or reuse) an `ObjectStore` in `session`'s `RuntimeEnv` for
    /// `location`.
    ///
    /// Locations matching a configured storage entry get an isolated
    /// `lakelet-storage-{idx}-{scheme}://{authority}` registry URL so distinct
    /// prefix-scoped credentials on the same bucket never collide. Locations
    /// with no matched entry (HDFS, default credential chain, or in-memory
    /// test fixtures) use `{scheme}://{authority}` directly.
    pub fn register_object_store_for_location(
        &self,
        location: &str,
        session: &dyn Session,
    ) -> Result<(ObjectStoreUrl, Arc<dyn ObjectStore>)> {
        let (scheme, authority) = parse_location_schema_authority(location)?;
        let store_url_str = match self.resolve_storage(location) {
            Some((idx, _)) => format!("lakelet-storage-{idx}-{scheme}://{authority}"),
            None => format!("{scheme}://{authority}"),
        };
        let store_url = ObjectStoreUrl::parse(&store_url_str)?;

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
        match self.resolve_storage(location) {
            Some((_, StorageConfig::S3(s3_storage))) => {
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
                map.insert(
                    "s3.path-style-access".to_string(),
                    s3_storage.path_style_access.to_string(),
                );
            }
            Some((_, StorageConfig::Oss(oss_storage))) => {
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
    - "s3a://bucket/"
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
        for location in ["s3://bucket/table", "s3a://bucket/table"] {
            let op = manager.get_operator_for_location(location).unwrap();
            assert_eq!(op.info().name(), "bucket");
            assert_eq!(op.info().scheme(), "s3");
        }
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
    - "s3://bucket-b/"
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
    - "oss://oss-b/"
"#,
        )
        .unwrap();

        let manager = StorageManager::from_configs(&configs).unwrap();
        let Some((_, StorageConfig::S3(full_s3))) = manager.resolve_storage("s3://bucket-a/file")
        else {
            panic!("expected S3 storage for bucket-a");
        };
        assert_eq!(full_s3.region.as_deref(), Some("us-east-1"));
        assert_eq!(full_s3.endpoint.as_deref(), Some("http://127.0.0.1:9000"));
        assert_eq!(full_s3.access_key.as_deref(), Some("s3-ak"));
        assert_eq!(full_s3.secret_key.as_deref(), Some("s3-sk"));
        assert_eq!(full_s3.session_token.as_deref(), Some("s3-token"));
        assert!(full_s3.path_style_access);

        let Some((_, StorageConfig::S3(minimal_s3))) =
            manager.resolve_storage("s3://bucket-b/file")
        else {
            panic!("expected S3 storage for bucket-b");
        };
        assert!(minimal_s3.region.is_none());
        assert!(minimal_s3.endpoint.is_none());
        assert!(minimal_s3.access_key.is_none());
        assert!(minimal_s3.secret_key.is_none());
        assert!(minimal_s3.session_token.is_none());
        assert!(!minimal_s3.path_style_access);

        let Some((_, StorageConfig::Oss(full_oss))) = manager.resolve_storage("oss://oss-a/file")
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

        let Some((_, StorageConfig::Oss(minimal_oss))) =
            manager.resolve_storage("oss://oss-b/file")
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
        // Missing scope, scalar scope, and unknown fields fail deserialization.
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

        // Empty name, empty scope list, scheme mismatch, and duplicate scopes fail validation.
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
                "dup_within:\n  type: s3\n  scopes: [\"s3://bucket/\", \"s3://bucket/\"]\n",
                "duplicate storage scope",
            ),
            (
                "a:\n  type: s3\n  scopes: [\"s3://bucket/\"]\nb:\n  type: s3\n  scopes: [\"s3://bucket/\"]\n",
                "duplicate storage scope",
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
    fn test_case_sensitive_longest_prefix_matching() {
        let manager = parse_manager(
            r#"
fallback:
  type: s3
  scopes:
    - "s3://"
  access-key: "fallback-ak"
bucket_root:
  type: s3
  scopes:
    - "s3://lake/"
  access-key: "bucket-ak"
team_a:
  type: s3
  scopes:
    - "s3://lake/TeamA/"
  access-key: "team-a-ak"
team_a_lower:
  type: s3
  scopes:
    - "s3://lake/teama/"
  access-key: "team-a-lower-ak"
glob_literal:
  type: s3
  scopes:
    - "s3://lake/glob/*"
  access-key: "glob-ak"
"#,
        );

        let key_for = |loc: &str| match manager.resolve_storage(loc) {
            Some((_, StorageConfig::S3(s3))) => s3.access_key.as_deref(),
            _ => None,
        };

        assert_eq!(key_for("s3://other/file.parquet"), Some("fallback-ak"));
        assert_eq!(key_for("s3://lake/file.parquet"), Some("bucket-ak"));
        assert_eq!(key_for("s3://lake/TeamA/data.parquet"), Some("team-a-ak"));
        assert_eq!(
            key_for("s3://lake/teama/data.parquet"),
            Some("team-a-lower-ak")
        );
        // s3a:// is not implicitly matched by an s3:// scope.
        assert_eq!(key_for("s3a://lake/TeamA/data.parquet"), None);
        // Glob syntax is treated literally and falls back to the bucket prefix.
        assert_eq!(key_for("s3://lake/glob/file.parquet"), Some("bucket-ak"));
    }

    #[test]
    fn test_storage_manager_serde_round_trip() {
        let manager = parse_manager(S3_YAML);
        let serialized = serde_saphyr::to_string(&manager).unwrap();
        let restored: StorageManager = serde_saphyr::from_str(&serialized).unwrap();
        let Some((_, StorageConfig::S3(s3))) = restored.resolve_storage("s3://bucket/a") else {
            panic!("expected S3 storage after round trip");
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
        assert_eq!(s3_props["s3.path-style-access"], "true");
        assert!(!s3_props.contains_key("fs.oss.endpoint"));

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
    fn test_register_object_store_isolation_and_fallback() {
        let manager = parse_manager(
            r#"
team_a:
  type: s3
  scopes:
    - "s3://shared/team-a/"
  region: "us-east-1"
  endpoint: "http://127.0.0.1:9000"
  access-key: "ak-a"
  secret-key: "sk-a"
team_b:
  type: s3
  scopes:
    - "s3://shared/team-b/"
  region: "us-west-2"
  endpoint: "http://127.0.0.1:9001"
  access-key: "ak-b"
  secret-key: "sk-b"
"#,
        );
        let ctx = SessionContext::new();

        // Distinct prefix-scoped credentials on the same bucket get distinct registry URLs.
        let (url_a, store_a) = manager
            .register_object_store_for_location("s3://shared/team-a/t1", &ctx.state())
            .unwrap();
        let (url_b, store_b) = manager
            .register_object_store_for_location("s3://shared/team-b/t2", &ctx.state())
            .unwrap();
        assert_ne!(url_a.as_str(), url_b.as_str());
        assert!(!Arc::ptr_eq(&store_a, &store_b));

        // Repeated calls reuse the already registered store.
        let (url_a_again, store_a_again) = manager
            .register_object_store_for_location("s3://shared/team-a/t3", &ctx.state())
            .unwrap();
        assert_eq!(url_a.as_str(), url_a_again.as_str());
        assert!(Arc::ptr_eq(&store_a, &store_a_again));

        // Unmatched locations reuse any pre-registered store (e.g. InMemory test mocks).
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
    fn test_get_operator_caches_per_scope_and_authority() {
        let manager = parse_manager(
            r#"
team_a:
  type: s3
  scopes:
    - "s3://shared/team-a/"
    - "s3a://shared/team-a/"
  region: "us-east-1"
  endpoint: "http://127.0.0.1:9000"
  access-key: "ak-a"
  secret-key: "sk-a"
team_b:
  type: s3
  scopes:
    - "s3://shared/team-b/"
  region: "us-west-2"
  endpoint: "http://127.0.0.1:9001"
  access-key: "ak-b"
  secret-key: "sk-b"
"#,
        );

        let op_a1 = manager
            .get_operator_for_location("s3://shared/team-a/t1")
            .unwrap();
        let op_a2 = manager
            .get_operator_for_location("s3a://shared/team-a/t2")
            .unwrap();
        let op_b = manager
            .get_operator_for_location("s3://shared/team-b/t1")
            .unwrap();

        assert!(Arc::ptr_eq(&op_a1, &op_a2));
        assert!(!Arc::ptr_eq(&op_a1, &op_b));
        assert_eq!(manager.cached_operators.lock().unwrap().len(), 2);
    }
}
