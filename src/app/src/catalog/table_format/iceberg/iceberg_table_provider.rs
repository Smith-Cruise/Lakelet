use crate::catalog::TableDefinitionBuilder;
use crate::table_format::TableFormat;
use async_trait::async_trait;
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result;
use datafusion::common::{DataFusionError, ResolvedTableReference};
use datafusion::datasource::TableType;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::Transform;
use iceberg::table::Table;
use iceberg::{Catalog, TableIdent};
use iceberg_datafusion::{IcebergCatalogTableProvider, IcebergStaticTableProvider};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct IcebergTableProvider {
    inner_table: IcebergStaticTableProvider,
    // The catalog and table identifier are only required for writes.
    inner_catalog: Option<(Arc<dyn Catalog>, TableIdent)>,
    table_definition: String,
}

impl IcebergTableProvider {
    pub async fn try_new_from_table(
        table_reference: ResolvedTableReference,
        table_location: String,
        table: Table,
    ) -> Result<Self> {
        let table_definition = build_table_definition(&table_reference, &table_location, &table)?;
        let inner_table = IcebergStaticTableProvider::try_new_from_table(table)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(IcebergTableProvider {
            inner_table,
            inner_catalog: None,
            table_definition,
        })
    }

    pub(crate) async fn try_new_with_catalog(
        table_reference: ResolvedTableReference,
        table_location: String,
        table: Table,
        catalog: Arc<dyn Catalog>,
        ident: TableIdent,
    ) -> Result<Self> {
        let mut provider = Self::try_new_from_table(table_reference, table_location, table).await?;
        provider.inner_catalog = Some((catalog, ident));
        Ok(provider)
    }
}

fn build_table_definition(
    table_reference: &ResolvedTableReference,
    table_location: &str,
    table: &Table,
) -> Result<String> {
    let table_schema = schema_to_arrow_schema(table.metadata().current_schema())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_column_names = build_partition_column_names(table)?;

    Ok(TableDefinitionBuilder::new(
        table_reference.clone(),
        table_location,
        TableFormat::Iceberg,
        table_schema,
    )
    .with_partition_column_names(partition_column_names)
    .build())
}

fn build_partition_column_names(table: &Table) -> Result<Vec<String>> {
    let iceberg_schema = table.metadata().current_schema();
    table
        .metadata()
        .default_partition_spec()
        .fields()
        .iter()
        .filter(|partition_field| partition_field.transform != Transform::Void)
        .map(|partition_field| {
            let source_field = iceberg_schema
                .field_by_id(partition_field.source_id)
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "partition source field id {} not found",
                        partition_field.source_id
                    ))
                })?;
            Ok(source_field.name.clone())
        })
        .collect()
}

#[async_trait]
impl TableProvider for IcebergTableProvider {
    fn schema(&self) -> Arc<Schema> {
        self.inner_table.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner_table.table_type()
    }

    fn get_table_definition(&self) -> Option<&str> {
        Some(&self.table_definition)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner_table
            .scan(state, projection, filters, limit)
            .await
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match &self.inner_catalog {
            Some((catalog, ident)) => {
                IcebergCatalogTableProvider::try_new(
                    catalog.clone(),
                    ident.namespace.clone(),
                    &ident.name,
                )
                .await?
                .insert_into(state, input, op)
                .await
            }
            None => self.inner_table.insert_into(state, input, op).await,
        }
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.inner_table.supports_filters_pushdown(filters)
    }
}
