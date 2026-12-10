use crate::catalog::TableDefinitionBuilder;
use crate::table_format::TableFormat;
use async_trait::async_trait;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{ResolvedTableReference, Result};
use datafusion::datasource::TableType;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use paimon::arrow::build_target_arrow_schema;
use paimon::spec::{ROW_ID_FIELD_NAME, SEQUENCE_NUMBER_FIELD_NAME};
use paimon_datafusion::PaimonTableProvider;
use std::sync::Arc;

const PAIMON_SYSTEM_FIELD: &str = "lakelet.paimon.system_field";

pub(crate) fn is_paimon_system_field(field: &Field) -> bool {
    field.metadata().get(PAIMON_SYSTEM_FIELD) == Some(field.name())
}

#[derive(Debug)]
pub struct LakeletPaimonTableProvider {
    inner_provider: PaimonTableProvider,
    table_definition: String,
    read_schema: SchemaRef,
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
        let read_schema = inner_provider.schema();
        let fields = read_schema.fields().iter().map(|field| {
            if matches!(
                field.name().as_str(),
                ROW_ID_FIELD_NAME | SEQUENCE_NUMBER_FIELD_NAME
            ) && !schema
                .fields()
                .iter()
                .any(|declared| declared.name() == field.name())
            {
                let mut metadata = field.metadata().clone();
                metadata.insert(PAIMON_SYSTEM_FIELD.to_string(), field.name().clone());
                return Arc::new(field.as_ref().clone().with_metadata(metadata));
            }
            Arc::clone(field)
        });
        let read_schema = Arc::new(Schema::new_with_metadata(
            fields.collect::<Vec<_>>(),
            read_schema.metadata().clone(),
        ));
        Ok(Self {
            inner_provider,
            table_definition,
            read_schema,
        })
    }
}

#[async_trait]
impl TableProvider for LakeletPaimonTableProvider {
    fn schema(&self) -> SchemaRef {
        self.read_schema.clone()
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
