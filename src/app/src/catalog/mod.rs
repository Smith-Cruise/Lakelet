pub(crate) mod benchmark;
mod common;
pub(crate) mod glue;
pub(crate) mod hms;
mod iceberg;
pub(crate) mod internal;
pub(crate) mod manager;
pub(crate) mod paimon_fs;
pub(crate) mod statistics;
pub(crate) mod table_format;

use crate::LakeletContext;
use crate::catalog::glue::GlueCatalog;
use crate::catalog::hms::HMSCatalog;
use crate::catalog::iceberg::hadoop::IcebergHadoopCatalog;
use crate::catalog::iceberg::rest::IcebergRestCatalog;
use crate::catalog::internal::InternalCatalog;
use crate::catalog::paimon_fs::PaimonFSCatalog;
use async_trait::async_trait;
pub(crate) use common::SEARCH_SCORE_COLUMN;
pub(crate) use common::full_text_search::FullTextSearchRequest;
pub(crate) use common::table_definition_builder::TableDefinitionBuilder;
pub(crate) use common::vector_search::VectorSearchRequest;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{AsyncCatalogProvider, AsyncCatalogProviderList};
use datafusion::common::{ResolvedTableReference, Result, SchemaReference, not_impl_err};
use datafusion::logical_expr::sqlparser::ast::{CreateTable, FunctionArguments};
use datafusion::prelude::{DataFrame, SessionContext};
pub(crate) use internal::{INFORMATION_SCHEMA_SHOW_VARIABLES, INTERNAL_CATALOG};
pub(crate) use manager::{CatalogConfig, CatalogConfigs, CatalogManager};
use std::collections::HashMap;
use std::sync::Arc;
use table_format::TableFormat;

/// A catalog-independent CREATE TABLE request retaining the SQL type information.
pub struct CreateTableRequest<'a> {
    pub name: ResolvedTableReference,
    pub table_format: TableFormat,
    pub definition: &'a CreateTable,
    pub schema: CreateTableSchema,
    pub enable_ident_normalization: bool,
}

/// Column definitions supplied by SQL or derived from a query/table schema.
pub enum CreateTableSchema {
    Declared,
    Derived(SchemaRef),
}

/// Only a newly created table may receive the initial CTAS insert.
#[derive(Debug, PartialEq, Eq)]
pub enum CreateTableOutcome {
    Created,
    Skipped,
}

/// A procedure call with original arguments and a resolved table target.
pub struct CallProcedureRequest<'a> {
    pub table_format: TableFormat,
    pub table_name: ResolvedTableReference,
    pub procedure_name: String,
    pub procedure_args: &'a FunctionArguments,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableType {
    BaseTable,
    ViewTable,
}

impl TableType {
    pub fn as_str(&self) -> &'static str {
        match self {
            TableType::BaseTable => "BASE TABLE",
            TableType::ViewTable => "VIEW",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMeta {
    pub table_name: String,
    pub table_type: TableType,
}

#[async_trait]
pub trait LakeletCatalogProvider: AsyncCatalogProvider {
    async fn call_procedure(
        &self,
        _ctx: &SessionContext,
        request: &CallProcedureRequest<'_>,
    ) -> Result<DataFrame> {
        not_impl_err!(
            "CALL {:?}.{} is not supported by this catalog",
            request.table_format,
            request.procedure_name
        )
    }

    async fn list_schema_names(&self) -> Result<Vec<String>>;

    async fn list_tables(&self, schema_name: &str) -> Result<Vec<TableMeta>>;

    async fn schema_exist(&self, schema_name: &str) -> Result<bool>;

    fn default_table_format(&self) -> Option<TableFormat> {
        None
    }

    /// Create a persistent table using the resolved destination and requested format.
    async fn create_table(&self, request: &CreateTableRequest<'_>) -> Result<CreateTableOutcome> {
        not_impl_err!(
            "CREATE TABLE {} USING {:?} is not supported",
            request.name,
            request.table_format
        )
    }

    /// Create a schema, skipping an existing schema when SQL specifies IF NOT EXISTS.
    async fn create_schema(
        &self,
        name: &SchemaReference,
        _schema_location: Option<&str>,
        _if_not_exists: bool,
    ) -> Result<()> {
        not_impl_err!("CREATE SCHEMA {name} is not supported")
    }

    /// Drop a table at the fully resolved destination.
    async fn drop_table(&self, name: &ResolvedTableReference, _if_exists: bool) -> Result<()> {
        not_impl_err!("DROP TABLE {name} is not supported")
    }

    /// Drop a persistent view at the fully resolved destination.
    async fn drop_view(&self, name: &ResolvedTableReference, _if_exists: bool) -> Result<()> {
        not_impl_err!("DROP VIEW {name} is not supported")
    }

    /// Drop a schema, optionally including its contents.
    async fn drop_schema(
        &self,
        name: &SchemaReference,
        _if_exists: bool,
        _cascade: bool,
    ) -> Result<()> {
        not_impl_err!("DROP SCHEMA {name} is not supported")
    }
}

pub struct LakeletCatalogProviderList {
    // Every configured catalog gets a provider up front, so this map is
    // immutable afterwards and needs no lock. Providers build their metastore
    // clients lazily, so registering them all stays cheap.
    catalogs: HashMap<String, Arc<dyn LakeletCatalogProvider>>,
}

impl LakeletCatalogProviderList {
    #[cfg(test)]
    pub(crate) fn from_catalogs(
        catalogs: HashMap<String, Arc<dyn LakeletCatalogProvider>>,
    ) -> Self {
        Self { catalogs }
    }

    pub fn new(lakelet_context: Arc<LakeletContext>) -> Result<LakeletCatalogProviderList> {
        let mut catalogs = HashMap::new();
        for (catalog_name, catalog_config) in lakelet_context.catalog_manager.list_catalogs() {
            let catalog = build_catalog_provider(&lakelet_context, &catalog_name, catalog_config)?;
            catalogs.insert(catalog_name, catalog);
        }
        Ok(Self { catalogs })
    }

    pub fn get_catalog(&self, catalog_name: &str) -> Option<Arc<dyn LakeletCatalogProvider>> {
        self.catalogs.get(catalog_name).cloned()
    }

    /// The names of every configured catalog, in no particular order.
    pub fn catalog_names(&self) -> Vec<String> {
        self.catalogs.keys().cloned().collect()
    }
}

fn build_catalog_provider(
    lakelet_context: &Arc<LakeletContext>,
    catalog_name: &str,
    catalog_config: CatalogConfig,
) -> Result<Arc<dyn LakeletCatalogProvider>> {
    let catalog: Arc<dyn LakeletCatalogProvider> = match catalog_config {
        CatalogConfig::Tpch(_) => Arc::new(benchmark::BenchmarkCatalog::new(
            benchmark::BenchmarkKind::Tpch,
            lakelet_context.runtime_manager.cpu_handle(),
        )),
        CatalogConfig::Tpcds(_) => Arc::new(benchmark::BenchmarkCatalog::new(
            benchmark::BenchmarkKind::Tpcds,
            lakelet_context.runtime_manager.cpu_handle(),
        )),
        CatalogConfig::IcebergHadoop(config) => Arc::new(IcebergHadoopCatalog::try_new(
            catalog_name.to_string(),
            Arc::new(config),
            lakelet_context.storage_manager.clone(),
        )?),
        CatalogConfig::IcebergRest(config) => Arc::new(IcebergRestCatalog::new(
            catalog_name.to_string(),
            Arc::new(config),
            lakelet_context.storage_manager.clone(),
        )),
        CatalogConfig::Internal => Arc::new(InternalCatalog::new(lakelet_context.clone())),
        CatalogConfig::HMS(hms_catalog) => Arc::new(HMSCatalog::new(
            catalog_name.to_string(),
            lakelet_context.clone(),
            Arc::new(hms_catalog),
        )),
        CatalogConfig::GLUE(glue_catalog) => Arc::new(GlueCatalog::new(
            catalog_name.to_string(),
            lakelet_context.clone(),
            Arc::new(glue_catalog),
        )),
        CatalogConfig::PaimonFS(paimon_fs_catalog) => Arc::new(PaimonFSCatalog::try_new(
            catalog_name.to_string(),
            lakelet_context.clone(),
            Arc::new(paimon_fs_catalog),
        )?),
    };
    Ok(catalog)
}

#[async_trait]
impl AsyncCatalogProviderList for LakeletCatalogProviderList {
    async fn catalog(&self, catalog_name: &str) -> Result<Option<Arc<dyn AsyncCatalogProvider>>> {
        let Some(catalog) = self.get_catalog(catalog_name) else {
            return Ok(None);
        };
        Ok(Some(catalog))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_catalog_provider_list_registers_configured_catalogs() {
        let provider_list =
            LakeletCatalogProviderList::new(Arc::new(LakeletContext::default())).unwrap();
        let first = provider_list
            .catalog(INTERNAL_CATALOG)
            .await
            .unwrap()
            .unwrap();
        let second = provider_list
            .catalog(INTERNAL_CATALOG)
            .await
            .unwrap()
            .unwrap();
        // Repeated resolution returns the same registered provider instance.
        assert!(Arc::ptr_eq(&first, &second));
        assert!(provider_list.catalog("missing").await.unwrap().is_none());
    }
}
