use crate::catalog::TableDefinitionBuilder;
use crate::table_format::TableFormat;
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{ResolvedTableReference, Result};
use datafusion::datasource::TableType;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use paimon::arrow::build_target_arrow_schema;
use paimon_datafusion::PaimonTableProvider;
use std::sync::Arc;

#[derive(Debug)]
pub struct LakeletPaimonTableProvider {
    inner_provider: PaimonTableProvider,
    table_definition: String,
}

impl LakeletPaimonTableProvider {
    pub fn try_new(
        table_reference: ResolvedTableReference,
        table_location: String,
        inner_provider: PaimonTableProvider,
    ) -> Result<Self> {
        let schema = inner_provider.table().schema();
        // Use the declared fields because the scan schema can include system columns.
        let table_schema =
            build_target_arrow_schema(schema.fields()).map_err(super::to_datafusion_error)?;
        let table_definition = TableDefinitionBuilder::new(
            table_reference,
            table_location,
            TableFormat::Paimon,
            Arc::unwrap_or_clone(table_schema),
        )
        .with_primary_key_column_names(schema.primary_keys().to_vec())
        .with_partition_column_names(schema.partition_keys().to_vec())
        .with_table_options(schema.options().clone())
        .build();
        Ok(Self {
            inner_provider,
            table_definition,
        })
    }

    pub(super) fn inner_provider(&self) -> &PaimonTableProvider {
        &self.inner_provider
    }
}

#[async_trait]
impl TableProvider for LakeletPaimonTableProvider {
    fn schema(&self) -> SchemaRef {
        self.inner_provider.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner_provider.table_type()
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
        self.inner_provider
            .scan(state, projection, filters, limit)
            .await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.inner_provider.supports_filters_pushdown(filters)
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner_provider
            .insert_into(state, input, insert_op)
            .await
    }
}
