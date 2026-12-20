use crate::catalog::common::metastore_ddl::table_location;
use crate::catalog::statistics::TableStatisticsRequest;
use crate::catalog::statistics::glue::GlueTableStatisticsLoader;
use crate::catalog::{LakeletCatalogProvider, TableMeta, TableType};
use crate::context::LakeletContext;
use crate::table_format::hive::GlueTableSchemaBuilder;
use crate::table_format::hive::hive_partition::HivePartition;
use crate::table_format::hive::hive_storage_info::HiveStorageInfo;
use crate::table_format::table_format_detector::TableFormatDetector;
use crate::table_format::table_provider_builder::TableProviderBuilder;
use crate::table_format::{TableFormat, parse_table_reference};
use async_trait::async_trait;
use aws_config::Region;
use aws_sdk_glue::Client;
use aws_sdk_glue::config::Credentials;
use aws_sdk_glue::types::{DatabaseInput, Table};
use datafusion::catalog::{AsyncCatalogProvider, AsyncSchemaProvider, TableProvider};
use datafusion::common::{ResolvedTableReference, Result, SchemaReference, Statistics, exec_err};
use datafusion::error::DataFusionError;
use lakelet_storage::storage::Storage;
use lakelet_storage::storage_utils::StorageUtils;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::OnceCell;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlueCatalogConfig {
    pub name: String,
    #[serde(rename = "aws-glue-region")]
    pub aws_glue_region: Option<String>,
    #[serde(rename = "aws-glue-access-key")]
    pub aws_glue_access_key: Option<String>,
    #[serde(rename = "aws-glue-secret-key")]
    pub aws_glue_secret_key: Option<String>,
    #[serde(rename = "aws-glue-endpoint")]
    pub aws_glue_endpoint: Option<String>,
    #[serde(flatten, default, deserialize_with = "Storage::deserialize_flattened")]
    pub storage: Storage,
}

pub struct GlueCatalog {
    lakelet_context: Arc<LakeletContext>,
    config: Arc<GlueCatalogConfig>,
    // Lazily built once; the catalog provider list caches GlueCatalog itself,
    // so the client (and its connection pool) outlives a single statement.
    client: OnceCell<Client>,
}

impl GlueCatalog {
    pub fn new(lakelet_context: Arc<LakeletContext>, config: Arc<GlueCatalogConfig>) -> Self {
        Self {
            lakelet_context,
            config,
            client: OnceCell::new(),
        }
    }

    async fn client(&self) -> Client {
        self.client
            .get_or_init(|| self.build_glue_client())
            .await
            // The aws sdk Client is Arc-backed; clones share the connection pool.
            .clone()
    }

    async fn get_table(
        &self,
        name: &ResolvedTableReference,
        if_exists: bool,
    ) -> Result<Option<Table>> {
        let result = self
            .client()
            .await
            .get_table()
            .database_name(name.schema.as_ref())
            .name(name.table.as_ref())
            .send()
            .await;
        let Some(output) = handle_missing(result, if_exists)? else {
            return Ok(None);
        };
        let table = output.table.ok_or_else(|| {
            DataFusionError::Execution(format!("Glue returned no table for {name}"))
        })?;
        Ok(Some(table))
    }

    async fn delete_table(&self, name: &ResolvedTableReference, if_exists: bool) -> Result<bool> {
        let result = self
            .client()
            .await
            .delete_table()
            .database_name(name.schema.as_ref())
            .name(name.table.as_ref())
            .send()
            .await;
        Ok(handle_missing(result, if_exists)?.is_some())
    }

    async fn build_glue_client(&self) -> Client {
        let config = &self.config;
        let mut aws_config = aws_config::defaults(aws_config::BehaviorVersion::latest());
        if let (Some(access_key), Some(secret_key)) =
            (&config.aws_glue_access_key, &config.aws_glue_secret_key)
        {
            let credential_provider =
                Credentials::new(access_key, secret_key, None, None, "Lakelet");
            aws_config = aws_config.credentials_provider(credential_provider);
        }
        if let Some(region) = &config.aws_glue_region {
            aws_config = aws_config.region(Region::new(region.clone()));
        }
        if let Some(endpoint) = &config.aws_glue_endpoint {
            aws_config = aws_config.endpoint_url(endpoint.clone());
        }
        let aws_config = aws_config.load().await;
        Client::new(&aws_config)
    }
}

#[async_trait]
impl AsyncCatalogProvider for GlueCatalog {
    async fn schema(&self, schema_name: &str) -> Result<Option<Arc<dyn AsyncSchemaProvider>>> {
        if !self.schema_exist(schema_name).await? {
            return Ok(None);
        }
        let glue_client = self.client().await;
        Ok(Some(Arc::new(GlueSchema::new(
            glue_client,
            self.lakelet_context.clone(),
            self.config.clone(),
            schema_name.to_string(),
        ))))
    }
}

pub struct GlueSchema {
    glue_client: Client,
    lakelet_context: Arc<LakeletContext>,
    config: Arc<GlueCatalogConfig>,
    schema_name: String,
}

impl GlueSchema {
    pub fn new(
        glue_client: Client,
        lakelet_context: Arc<LakeletContext>,
        config: Arc<GlueCatalogConfig>,
        schema_name: String,
    ) -> Self {
        Self {
            glue_client,
            lakelet_context,
            config,
            schema_name,
        }
    }
}

#[async_trait]
impl AsyncSchemaProvider for GlueSchema {
    async fn table(&self, tbl_name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let (table_name, metadata_table_type) = parse_table_reference(tbl_name)?;

        let resp = match self
            .glue_client
            .get_table()
            .database_name(&self.schema_name)
            .name(table_name.as_str())
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|err| err.is_entity_not_found_exception()) =>
            {
                return Ok(None);
            }
            Err(err) => return Err(DataFusionError::External(Box::new(err))),
        };

        let glue_table = match resp.table {
            Some(glue_table) => glue_table,
            None => return Ok(None),
        };

        let table_reference = ResolvedTableReference {
            catalog: self.config.name.as_str().into(),
            schema: self.schema_name.as_str().into(),
            table: glue_table.name.as_str().into(),
        };
        let glue_table_properties = match &glue_table.parameters {
            Some(parameters) => parameters.clone(),
            None => {
                return Err(DataFusionError::Internal(
                    "glue table's parameters are missing".to_string(),
                ));
            }
        };

        let storage_descriptor = glue_table.storage_descriptor.as_ref().ok_or_else(|| {
            DataFusionError::Internal("Storage descriptor not existed".to_string())
        })?;
        let table_location = get_table_location(&glue_table)
            .map(str::to_owned)
            .ok_or_else(|| DataFusionError::Internal("location not existed".to_string()))?;
        let table_format = TableFormatDetector::default()
            .with_table_properties(&glue_table_properties)
            .with_table_type(glue_table.table_type())
            .with_input_format(storage_descriptor.input_format())
            .detect()?;
        let (hive_storage_info, hive_partitions) = if table_format == TableFormat::Hive {
            let table_schema = GlueTableSchemaBuilder::new(&glue_table).build()?;
            let table_statistics = if metadata_table_type.is_none() {
                let statistics_loader = GlueTableStatisticsLoader::new(&self.glue_client);
                self.lakelet_context
                    .statistics_manager
                    .load(
                        TableStatisticsRequest::new(
                            &table_reference,
                            &table_schema,
                            &glue_table_properties,
                        ),
                        &statistics_loader,
                    )
                    .await
            } else {
                Statistics::new_unknown(table_schema.table_schema())
            };
            let hive_storage_info = HiveStorageInfo::try_new_from_glue_table(
                table_schema,
                table_statistics,
                &glue_table,
            )?;
            let hive_partitions = if !hive_storage_info
                .table_schema
                .table_partition_cols()
                .is_empty()
            {
                let paginator = self
                    .glue_client
                    .get_partitions()
                    .database_name(&self.schema_name)
                    .table_name(table_name.as_str())
                    .into_paginator()
                    .send();
                tokio::pin!(paginator);

                let mut partitions = Vec::new();
                while let Some(page) = paginator.next().await {
                    let page = page.map_err(|e| DataFusionError::External(Box::new(e)))?;
                    partitions.extend(
                        page.partitions()
                            .iter()
                            .map(HivePartition::try_new_from_glue_partition)
                            .collect::<Result<Vec<_>>>()?,
                    );
                }
                partitions
            } else {
                vec![]
            };
            (Some(hive_storage_info), Some(hive_partitions))
        } else {
            (None, None)
        };

        let table_provider_builder = TableProviderBuilder::new(
            self.lakelet_context.clone(),
            table_location,
            table_reference,
            glue_table_properties,
            table_format,
            self.config.storage.clone(),
        )
        .with_metadata_table_type(metadata_table_type)
        .with_hive_storage_info(hive_storage_info)
        .with_hive_partitions(hive_partitions);

        Ok(Some(table_provider_builder.build().await?))
    }
}

fn get_table_location(table: &aws_sdk_glue::types::Table) -> Option<&str> {
    let property = |key: &str| table.parameters()?.get(key).map(String::as_str);
    table_location(
        property("table_type"),
        property("paimon_location"),
        table.storage_descriptor().and_then(|sd| sd.location()),
    )
}

fn handle_missing<T, E: Into<aws_sdk_glue::Error>>(
    response: std::result::Result<T, E>,
    if_exists: bool,
) -> Result<Option<T>> {
    match response.map_err(Into::into) {
        Ok(value) => Ok(Some(value)),
        Err(aws_sdk_glue::Error::EntityNotFoundException(_)) if if_exists => Ok(None),
        Err(error) => Err(DataFusionError::External(Box::new(error))),
    }
}

#[async_trait]
impl LakeletCatalogProvider for GlueCatalog {
    async fn create_schema(
        &self,
        name: &SchemaReference,
        schema_location: Option<&str>,
        if_not_exists: bool,
    ) -> Result<()> {
        let input = DatabaseInput::builder()
            .name(name.schema_name())
            .set_location_uri(schema_location.map(str::to_owned))
            .build()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        match self
            .client()
            .await
            .create_database()
            .database_input(input)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(e)
                if if_not_exists
                    && e.as_service_error()
                        .is_some_and(|e| e.is_already_exists_exception()) =>
            {
                Ok(())
            }
            Err(e) => Err(DataFusionError::External(Box::new(e))),
        }
    }

    async fn drop_schema(
        &self,
        name: &SchemaReference,
        if_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        let db = name.schema_name();
        let client = self.client().await;
        let Some(output) = handle_missing(client.get_database().name(db).send().await, if_exists)?
        else {
            return Ok(());
        };
        // Glue DeleteDatabase always cascades. Finish listing before deleting any entries.
        let mut tables = self.list_tables(db).await?;
        if !cascade && !tables.is_empty() {
            return exec_err!("Schema {name} is not empty");
        }
        tables.sort_by_key(|table| table.table_type != TableType::ViewTable);
        for table in tables {
            let name = ResolvedTableReference {
                catalog: self.config.name.as_str().into(),
                schema: db.into(),
                table: table.table_name.into(),
            };
            if table.table_type == TableType::ViewTable {
                self.drop_view(&name, true).await?;
            } else {
                self.drop_table(&name, true).await?;
            }
        }

        let result = client.delete_database().name(db).send().await;
        if handle_missing(result, if_exists)?.is_some()
            && let Some(location) = output.database().and_then(|d| d.location_uri())
        {
            let dir_location = format!("{}/", location.trim_end_matches('/'));
            if let Err(e) = StorageUtils::delete(&self.config.storage, &dir_location, false).await {
                eprintln!("Warning: could not delete empty schema directory {location}: {e}");
            }
        }
        Ok(())
    }

    async fn drop_table(&self, name: &ResolvedTableReference, if_exists: bool) -> Result<()> {
        let Some(table) = self.get_table(name, if_exists).await? else {
            return Ok(());
        };
        if !matches!(table.table_type(), Some("MANAGED_TABLE" | "EXTERNAL_TABLE")) {
            return exec_err!(
                "Cannot DROP TABLE {name}: metastore type is {}",
                table.table_type().unwrap_or("unknown")
            );
        }
        if self.delete_table(name, if_exists).await?
            && table.table_type() == Some("MANAGED_TABLE")
            && let Some(location) = table
                .storage_descriptor()
                .and_then(|sd| sd.location())
                .filter(|s| !s.is_empty())
        {
            let dir_location = format!("{}/", location.trim_end_matches('/'));
            StorageUtils::delete(&self.config.storage, &dir_location, true).await?;
        }
        Ok(())
    }

    async fn drop_view(&self, name: &ResolvedTableReference, if_exists: bool) -> Result<()> {
        if let Some(table) = self.get_table(name, if_exists).await? {
            if table.table_type() != Some("VIRTUAL_VIEW") {
                return exec_err!(
                    "Cannot DROP VIEW {name}: metastore type is {}",
                    table.table_type().unwrap_or("unknown")
                );
            }
            self.delete_table(name, if_exists).await?;
        }
        Ok(())
    }

    async fn list_schema_names(&self) -> Result<Vec<String>> {
        let glue_client = self.client().await;
        let paginator = glue_client.get_databases().into_paginator().send();
        tokio::pin!(paginator);

        let mut schema_names = Vec::new();
        while let Some(page) = paginator.next().await {
            let page = page.map_err(|e| DataFusionError::External(Box::new(e)))?;
            for database in page.database_list() {
                schema_names.push(database.name.clone());
            }
        }

        Ok(schema_names)
    }

    async fn list_tables(&self, schema_name: &str) -> Result<Vec<TableMeta>> {
        let glue_client = self.client().await;
        let paginator = glue_client
            .get_tables()
            .database_name(schema_name)
            .into_paginator()
            .send();
        tokio::pin!(paginator);

        let mut tables = Vec::new();
        while let Some(page) = paginator.next().await {
            let page = page.map_err(|e| DataFusionError::External(Box::new(e)))?;
            for table in page.table_list() {
                let table_type = if table.table_type() == Some("VIRTUAL_VIEW") {
                    TableType::ViewTable
                } else {
                    TableType::BaseTable
                };
                tables.push(TableMeta {
                    table_name: table.name.clone(),
                    table_type,
                });
            }
        }

        Ok(tables)
    }

    async fn schema_exist(&self, schema_name: &str) -> Result<bool> {
        let glue_client = self.client().await;
        match glue_client.get_database().name(schema_name).send().await {
            Ok(_) => Ok(true),
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|err| err.is_entity_not_found_exception()) =>
            {
                Ok(false)
            }
            Err(err) => Err(DataFusionError::External(Box::new(err))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_glue_catalog_config() {
        let config: GlueCatalogConfig = toml::from_str(
            r#"
            name = "glue_local"
            aws-glue-region = "us-east-1"
            aws-glue-access-key = "access-key"
            aws-glue-secret-key = "secret-key"
            aws-glue-endpoint = "http://127.0.0.1:4566"
            "#,
        )
        .unwrap();

        assert_eq!(config.name, "glue_local");
        assert_eq!(config.aws_glue_region.as_deref(), Some("us-east-1"));
        assert_eq!(config.aws_glue_access_key.as_deref(), Some("access-key"));
        assert_eq!(config.aws_glue_secret_key.as_deref(), Some("secret-key"));
        assert_eq!(
            config.aws_glue_endpoint.as_deref(),
            Some("http://127.0.0.1:4566")
        );
    }
}
