use super::schema::IcebergSchema;
use super::to_datafusion_error;
use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{AsyncCatalogProvider, AsyncSchemaProvider};
use datafusion::common::{DataFusionError, Result};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

use crate::catalog::{LakeletCatalogProvider, TableMeta, TableType};
use crate::table_format::iceberg::iceberg_file_io::IcebergStorageFactory;
use lakelet_storage::storage::StorageManager;

// Upstream exports constants for `uri` and `warehouse` only.
/// Bearer token forwarded to the REST catalog.
const REST_CATALOG_PROP_TOKEN: &str = "token";
/// `header.`-prefixed props become request headers; ask the catalog to vend
/// per-table storage credentials.
const ACCESS_DELEGATION_HEADER_PROP: &str = "header.X-Iceberg-Access-Delegation";
const VENDED_CREDENTIALS: &str = "vended-credentials";

const fn default_vended_credentials() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergRestCatalogConfig {
    pub uri: String,
    pub warehouse: Option<String>,
    pub token: Option<String>,
    #[serde(rename = "vended-credentials", default = "default_vended_credentials")]
    pub vended_credentials: bool,
}

impl IcebergRestCatalogConfig {
    fn properties(&self) -> HashMap<String, String> {
        let mut props = HashMap::from([(REST_CATALOG_PROP_URI.into(), self.uri.clone())]);
        if self.vended_credentials {
            props.insert(
                ACCESS_DELEGATION_HEADER_PROP.into(),
                VENDED_CREDENTIALS.into(),
            );
        }
        if let Some(warehouse) = &self.warehouse {
            props.insert(REST_CATALOG_PROP_WAREHOUSE.into(), warehouse.clone());
        }
        if let Some(token) = &self.token {
            props.insert(REST_CATALOG_PROP_TOKEN.into(), token.clone());
        }
        props
    }
}

fn namespace_from_schema(name: &str) -> Result<NamespaceIdent> {
    if name.split('.').any(str::is_empty) {
        return Err(DataFusionError::Plan(
            "Iceberg namespace components must not be empty".into(),
        ));
    }
    NamespaceIdent::from_strs(name.split('.')).map_err(to_datafusion_error)
}

pub(crate) struct IcebergRestCatalog {
    catalog_name: String,
    config: Arc<IcebergRestCatalogConfig>,
    storage_manager: Arc<StorageManager>,
    inner_catalog: Arc<OnceCell<Arc<dyn Catalog>>>,
}

impl IcebergRestCatalog {
    pub(crate) fn new(
        catalog_name: String,
        config: Arc<IcebergRestCatalogConfig>,
        storage_manager: Arc<StorageManager>,
    ) -> Self {
        Self {
            catalog_name,
            config,
            storage_manager,
            inner_catalog: Arc::new(OnceCell::new()),
        }
    }

    async fn get_inner_catalog(&self) -> Result<Arc<dyn Catalog>> {
        self.inner_catalog
            .get_or_try_init(|| async {
                let client = RestCatalogBuilder::default()
                    .with_storage_factory(Arc::new(IcebergStorageFactory::new(
                        self.storage_manager.clone(),
                        self.config.vended_credentials,
                    )))
                    .load(&self.catalog_name, self.config.properties())
                    .await
                    .map_err(to_datafusion_error)?;
                Ok(Arc::new(client) as Arc<dyn Catalog>)
            })
            .await
            .cloned()
    }
}

#[async_trait]
impl LakeletCatalogProvider for IcebergRestCatalog {
    async fn list_schema_names(&self) -> Result<Vec<String>> {
        let mut names: Vec<_> = self
            .get_inner_catalog()
            .await?
            .list_namespaces(None)
            .await
            .map_err(to_datafusion_error)?
            .into_iter()
            .map(|namespace| namespace.to_string())
            .collect();
        names.sort();
        Ok(names)
    }

    async fn list_tables(&self, schema_name: &str) -> Result<Vec<TableMeta>> {
        Ok(self
            .get_inner_catalog()
            .await?
            .list_tables(&namespace_from_schema(schema_name)?)
            .await
            .map_err(to_datafusion_error)?
            .into_iter()
            .map(|table| TableMeta {
                table_name: table.name,
                table_type: TableType::BaseTable,
            })
            .collect())
    }

    async fn schema_exist(&self, schema_name: &str) -> Result<bool> {
        self.get_inner_catalog()
            .await?
            .namespace_exists(&namespace_from_schema(schema_name)?)
            .await
            .map_err(to_datafusion_error)
    }
}

#[async_trait]
impl AsyncCatalogProvider for IcebergRestCatalog {
    async fn schema(&self, name: &str) -> Result<Option<Arc<dyn AsyncSchemaProvider>>> {
        let client = self.get_inner_catalog().await?;
        let namespace = namespace_from_schema(name)?;
        if !client
            .namespace_exists(&namespace)
            .await
            .map_err(to_datafusion_error)?
        {
            return Ok(None);
        }
        Ok(Some(Arc::new(IcebergSchema {
            inner_catalog: client,
            catalog_name: self.catalog_name.clone(),
            namespace,
        })))
    }
}
