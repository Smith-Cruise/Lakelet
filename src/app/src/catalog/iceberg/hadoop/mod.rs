mod catalog;
mod ddl;

use async_trait::async_trait;
use datafusion::catalog::{AsyncCatalogProvider, AsyncSchemaProvider};
use datafusion::common::{ResolvedTableReference, Result, SchemaReference, not_impl_err, plan_err};
use iceberg::spec::FormatVersion;
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use serde::{Deserialize, Serialize};
use sqlparser::ast::{ObjectType, SchemaName, Statement};
use std::{collections::HashMap, sync::Arc};

use super::schema::IcebergSchema;
use super::to_datafusion_error;
use crate::catalog::table_format::TableFormat;
use crate::catalog::{CreateTableOutcome, CreateTableRequest, LakeletCatalogProvider};
use catalog::HadoopCatalog;
use lakelet_storage::storage::Storage;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergHadoopCatalogConfig {
    pub name: String,
    pub warehouse: String,
    #[serde(flatten, default, deserialize_with = "Storage::deserialize_flattened")]
    pub storage: Storage,
}

pub(crate) struct IcebergHadoopCatalog {
    name: String,
    catalog: Arc<HadoopCatalog>,
}

impl IcebergHadoopCatalog {
    pub(crate) fn try_new(config: Arc<IcebergHadoopCatalogConfig>) -> Result<Self> {
        Ok(Self {
            name: config.name.clone(),
            catalog: Arc::new(HadoopCatalog::new(&config)?),
        })
    }
}

#[async_trait]
impl AsyncCatalogProvider for IcebergHadoopCatalog {
    async fn schema(&self, name: &str) -> Result<Option<Arc<dyn AsyncSchemaProvider>>> {
        if !self.schema_exist(name).await? {
            return Ok(None);
        }
        Ok(Some(Arc::new(IcebergSchema {
            inner_catalog: self.catalog.clone(),
            catalog_name: self.name.clone(),
            namespace: NamespaceIdent::new(name.to_owned()),
        })))
    }
}

#[async_trait]
impl LakeletCatalogProvider for IcebergHadoopCatalog {
    async fn list_schema_names(&self) -> Result<Vec<String>> {
        Ok(self
            .catalog
            .list_namespaces(None)
            .await
            .map_err(to_datafusion_error)?
            .into_iter()
            .map(|ns| ns.to_string())
            .collect())
    }

    async fn list_table_names(&self, schema: &str) -> Result<Vec<String>> {
        Ok(self
            .catalog
            .list_tables(&NamespaceIdent::new(schema.to_owned()))
            .await
            .map_err(to_datafusion_error)?
            .into_iter()
            .map(|ident| ident.name)
            .collect())
    }

    async fn schema_exist(&self, schema: &str) -> Result<bool> {
        self.catalog
            .namespace_exists(&NamespaceIdent::new(schema.to_owned()))
            .await
            .map_err(to_datafusion_error)
    }

    fn default_table_format(&self) -> Option<TableFormat> {
        Some(TableFormat::Iceberg)
    }

    async fn create_schema(&self, name: &SchemaReference, stmt: &Statement) -> Result<()> {
        let Statement::CreateSchema {
            schema_name: SchemaName::Simple(_),
            if_not_exists,
            with: None,
            options: None,
            default_collate_spec: None,
            clone: None,
        } = stmt
        else {
            return not_impl_err!(
                "Iceberg Hadoop catalog supports CREATE SCHEMA [IF NOT EXISTS] name"
            );
        };
        match self
            .catalog
            .create_namespace(
                &NamespaceIdent::new(name.schema_name().to_owned()),
                HashMap::new(),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if *if_not_exists && e.kind() == ErrorKind::NamespaceAlreadyExists => Ok(()),
            Err(e) => Err(to_datafusion_error(e)),
        }
    }

    async fn create_table(&self, request: &CreateTableRequest<'_>) -> Result<CreateTableOutcome> {
        if request.table_format != TableFormat::Iceberg {
            return plan_err!("Iceberg Hadoop catalog requires the Iceberg table format");
        }
        let schema = ddl::build_schema(request)?;
        let creation = TableCreation::builder()
            .name(request.name.table.to_string())
            .format_version(schema.calc_min_compatible_format().max(FormatVersion::V2))
            .schema(schema)
            .build();
        match self
            .catalog
            .create_table(
                &NamespaceIdent::new(request.name.schema.to_string()),
                creation,
            )
            .await
        {
            Ok(_) => Ok(CreateTableOutcome::Created),
            Err(e)
                if request.definition.if_not_exists
                    && e.kind() == ErrorKind::TableAlreadyExists =>
            {
                Ok(CreateTableOutcome::Skipped)
            }
            Err(e) => Err(to_datafusion_error(e)),
        }
    }

    async fn drop_table(&self, name: &ResolvedTableReference, stmt: &Statement) -> Result<()> {
        let Statement::Drop {
            object_type: ObjectType::Table,
            if_exists,
            cascade: false,
            restrict: false,
            purge: false,
            temporary: false,
            table: None,
            ..
        } = stmt
        else {
            return not_impl_err!(
                "Iceberg Hadoop catalog only supports DROP TABLE [IF EXISTS] name"
            );
        };
        let ident = TableIdent::new(
            NamespaceIdent::new(name.schema.to_string()),
            name.table.to_string(),
        );
        match self.catalog.drop_table(&ident).await {
            Ok(()) => Ok(()),
            Err(e)
                if *if_exists
                    && matches!(
                        e.kind(),
                        ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound
                    ) =>
            {
                Ok(())
            }
            Err(e) => Err(to_datafusion_error(e)),
        }
    }

    async fn drop_schema(&self, name: &SchemaReference, stmt: &Statement) -> Result<()> {
        let Statement::Drop {
            object_type: ObjectType::Schema,
            if_exists,
            cascade,
            purge: false,
            temporary: false,
            table: None,
            ..
        } = stmt
        else {
            return not_impl_err!(
                "Iceberg Hadoop catalog only supports DROP SCHEMA [IF EXISTS] name [CASCADE | RESTRICT]"
            );
        };
        let ns = NamespaceIdent::new(name.schema_name().to_owned());
        let result = if *cascade {
            self.catalog.drop_namespace_cascade(&ns).await
        } else {
            self.catalog.drop_namespace(&ns).await
        };
        match result {
            Ok(()) => Ok(()),
            Err(e) if *if_exists && e.kind() == ErrorKind::NamespaceNotFound => Ok(()),
            Err(e) => Err(to_datafusion_error(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LakeletContext;
    use crate::catalog::{CatalogConfigs, LakeletCatalogProviderList};
    use crate::sql::session::ExtendedSessionContext;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use tempfile::TempDir;

    async fn query_rows(session: &ExtendedSessionContext, sql: &str) -> Vec<Vec<Option<String>>> {
        let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| {
                    batch
                        .columns()
                        .iter()
                        .map(|column| {
                            (!column.is_null(row))
                                .then(|| array_value_to_string(column.as_ref(), row).unwrap())
                        })
                        .collect()
                })
            })
            .collect()
    }

    fn build_session(warehouse: &str) -> ExtendedSessionContext {
        let configs: CatalogConfigs = toml::from_str(&format!(
            "[[iceberg-hadoop]]\nname = 'lake'\nwarehouse = '{warehouse}'\n"
        ))
        .unwrap();
        let mut ctx = LakeletContext::default();
        Arc::make_mut(&mut ctx.catalog_manager)
            .load_catalogs(&configs)
            .unwrap();
        let ctx = Arc::new(ctx);
        let provider_list = Arc::new(LakeletCatalogProviderList::new(ctx.clone()).unwrap());
        ExtendedSessionContext::new(provider_list, ctx, Arc::new(RuntimeEnv::default()))
    }

    #[tokio::test]
    async fn test_iceberg_hadoop_end_to_end_sql() {
        let temp = TempDir::new().unwrap();
        let session = build_session(temp.path().to_str().unwrap());

        let catalogs = query_rows(&session, "SHOW CATALOGS").await;
        assert!(catalogs.contains(&vec![
            Some("lake".to_string()),
            Some("ICEBERG-HADOOP".to_string()),
        ]));

        // CREATE SCHEMA / IF NOT EXISTS
        session
            .sql("CREATE SCHEMA lake.sales")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .sql("CREATE SCHEMA IF NOT EXISTS lake.sales")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            query_rows(&session, "SHOW SCHEMAS FROM lake").await,
            vec![vec![Some("sales".to_string())]]
        );

        // CREATE TABLE, INSERT INTO, SELECT, metadata table
        session
            .sql("CREATE TABLE lake.sales.orders (id BIGINT NOT NULL, price DECIMAL(10, 2))")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .sql("CREATE TABLE IF NOT EXISTS lake.sales.orders (id INT) USING ICEBERG")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .sql("INSERT INTO lake.sales.orders VALUES (1, 12.50), (2, 19.75)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            query_rows(
                &session,
                "SELECT id, price FROM lake.sales.orders ORDER BY id"
            )
            .await,
            vec![
                vec![Some("1".to_string()), Some("12.50".to_string())],
                vec![Some("2".to_string()), Some("19.75".to_string())],
            ]
        );
        assert_eq!(
            query_rows(
                &session,
                "SELECT count(*) FROM lake.sales.`orders$snapshots`"
            )
            .await,
            vec![vec![Some("1".to_string())]]
        );

        // CTAS and CREATE TABLE LIKE
        session
            .sql("CREATE TABLE lake.sales.orders_ctas AS SELECT id, price, to_timestamp_nanos(id) AS ts FROM lake.sales.orders")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            query_rows(
                &session,
                "SELECT count(*), count(*) FILTER (WHERE ts = to_timestamp_nanos(1)) FROM lake.sales.orders_ctas",
            )
            .await,
            vec![vec![Some("2".to_string()), Some("1".to_string())]]
        );
        session
            .sql("CREATE TABLE lake.sales.orders_like LIKE lake.sales.orders")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            query_rows(&session, "SELECT count(*) FROM lake.sales.orders_like").await,
            vec![vec![Some("0".to_string())]]
        );

        // DROP TABLE and DROP SCHEMA (RESTRICT vs CASCADE)
        assert!(
            session
                .sql("DROP SCHEMA lake.sales RESTRICT")
                .await
                .is_err()
        );
        session
            .sql("DROP TABLE lake.sales.orders_like")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .sql("DROP TABLE IF EXISTS lake.sales.orders_like")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(
            session
                .sql("DROP TABLE lake.sales.orders_like")
                .await
                .is_err()
        );

        session
            .sql("DROP SCHEMA lake.sales CASCADE")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .sql("DROP SCHEMA IF EXISTS lake.sales")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(
            query_rows(&session, "SHOW SCHEMAS FROM lake")
                .await
                .is_empty()
        );
    }
}
