use crate::catalog::benchmark::BenchmarkCatalogConfig;
use crate::catalog::iceberg::hadoop::IcebergHadoopCatalogConfig;
use crate::catalog::iceberg::rest::IcebergRestCatalogConfig;
use crate::glue_catalog::GlueCatalogConfig;
use crate::hms_catalog::HMSCatalogConfig;
use crate::internal_catalog::INTERNAL_CATALOG;
use crate::paimon_fs_catalog::PaimonFSCatalogConfig;
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub type CatalogConfigs = HashMap<String, CatalogConfig>;

#[allow(clippy::upper_case_acronyms)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum CatalogConfig {
    #[serde(skip)]
    Internal,
    #[serde(rename = "tpch")]
    Tpch(BenchmarkCatalogConfig),
    #[serde(rename = "tpcds")]
    Tpcds(BenchmarkCatalogConfig),
    #[serde(rename = "iceberg-hadoop")]
    IcebergHadoop(IcebergHadoopCatalogConfig),
    #[serde(rename = "iceberg-rest")]
    IcebergRest(IcebergRestCatalogConfig),
    #[serde(rename = "hms")]
    HMS(HMSCatalogConfig),
    #[serde(rename = "glue")]
    GLUE(GlueCatalogConfig),
    #[serde(rename = "paimon-fs")]
    PaimonFS(PaimonFSCatalogConfig),
}

#[derive(Debug, Clone)]
pub struct CatalogManager {
    catalogs: HashMap<String, CatalogConfig>,
}

impl Default for CatalogManager {
    fn default() -> Self {
        Self::new()
    }
}

impl CatalogManager {
    pub fn new() -> Self {
        let mut catalogs = HashMap::new();
        catalogs.insert(INTERNAL_CATALOG.to_string(), CatalogConfig::Internal);
        Self { catalogs }
    }

    fn add_catalog(&mut self, catalog_name: &str, catalog_config: CatalogConfig) -> Result<()> {
        if catalog_name.trim().is_empty() {
            return Err(DataFusionError::Configuration(
                "Catalog name must not be empty".to_string(),
            ));
        }
        if self.catalogs.contains_key(catalog_name) {
            Err(DataFusionError::Configuration(format!(
                "Catalog {} already exists",
                catalog_name
            )))
        } else {
            self.catalogs
                .insert(catalog_name.to_string(), catalog_config);
            Ok(())
        }
    }

    pub fn load_catalogs(&mut self, catalogs: &CatalogConfigs) -> Result<()> {
        for (name, config) in catalogs {
            self.add_catalog(name, config.clone())?;
        }
        Ok(())
    }

    pub fn get_catalog(&self, catalog_name: &str) -> Option<&CatalogConfig> {
        self.catalogs.get(catalog_name)
    }

    pub fn list_catalogs(&self) -> Vec<(String, CatalogConfig)> {
        self.catalogs
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn catalog_exists(&self, catalog_name: &str) -> bool {
        self.catalogs.contains_key(catalog_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_format_catalogs_from_config() {
        let configs: CatalogConfigs = serde_saphyr::from_str(
            r#"
tpch:
  type: tpch

tpcds:
  type: tpcds

paimon_fs_1:
  type: paimon-fs
  warehouse: "s3://bucket/warehouse"

iceberg_local:
  type: iceberg-hadoop
  warehouse: "s3://bucket/iceberg-warehouse"

iceberg_prod:
  type: iceberg-rest
  uri: "http://localhost:8181"
  vended-credentials: false
"#,
        )
        .unwrap();

        let mut catalog_manager = CatalogManager::new();
        catalog_manager.load_catalogs(&configs).unwrap();
        assert!(matches!(
            catalog_manager.get_catalog("tpch"),
            Some(CatalogConfig::Tpch(_))
        ));
        assert!(matches!(
            catalog_manager.get_catalog("tpcds"),
            Some(CatalogConfig::Tpcds(_))
        ));
        assert!(catalog_manager.catalog_exists("paimon_fs_1"));
        assert!(matches!(
            catalog_manager.get_catalog("paimon_fs_1"),
            Some(CatalogConfig::PaimonFS(_))
        ));
        let Some(CatalogConfig::IcebergHadoop(hadoop)) =
            catalog_manager.get_catalog("iceberg_local")
        else {
            panic!("iceberg_local should be an Iceberg Hadoop catalog");
        };
        assert_eq!(hadoop.warehouse, "s3://bucket/iceberg-warehouse");
        let Some(CatalogConfig::IcebergRest(rest)) = catalog_manager.get_catalog("iceberg_prod")
        else {
            panic!("iceberg_prod should be an Iceberg REST catalog");
        };
        assert!(!rest.vended_credentials);
    }

    #[test]
    fn test_load_catalogs_validation() {
        // Duplicate YAML keys are rejected by the YAML parser.
        assert!(
            serde_saphyr::from_str::<CatalogConfigs>(
                r#"
dup:
  type: hms
  metastore-uri: "127.0.0.1:9083"
dup:
  type: paimon-fs
  warehouse: "s3://bucket/warehouse"
"#,
            )
            .is_err()
        );

        // Internal catalog type is not deserializable from config.
        assert!(serde_saphyr::from_str::<CatalogConfigs>("c:\n  type: Internal\n").is_err());

        // Reserved `internal` name and empty names are rejected.
        for (yaml, expected) in [
            (
                format!("{INTERNAL_CATALOG}:\n  type: tpch\n"),
                "already exists",
            ),
            ("\"  \":\n  type: tpch\n".to_string(), "must not be empty"),
        ] {
            let configs: CatalogConfigs = serde_saphyr::from_str(&yaml).unwrap();
            let err = CatalogManager::new()
                .load_catalogs(&configs)
                .unwrap_err()
                .to_string();
            assert!(err.contains(expected), "{yaml}: {err}");
        }

        // Unknown fields (including legacy `name` or `s3-storage`) are rejected.
        for kind in ["tpch", "tpcds"] {
            assert!(
                serde_saphyr::from_str::<CatalogConfigs>(&format!(
                    "test:\n  type: {kind}\n  warehouse: /tmp\n"
                ))
                .is_err()
            );
            assert!(
                serde_saphyr::from_str::<CatalogConfigs>(&format!(
                    "test:\n  type: {kind}\n  name: test\n"
                ))
                .is_err()
            );
        }
        assert!(
            serde_saphyr::from_str::<CatalogConfigs>(
                r#"
hms_1:
  type: hms
  metastore-uri: "127.0.0.1:9083"
  s3-storage:
    region: "us-east-1"
"#,
            )
            .is_err()
        );
    }
}
