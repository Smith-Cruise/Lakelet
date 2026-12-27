use super::super::to_datafusion_error;
use crate::catalog::SEARCH_SCORE_COLUMN;
use datafusion::arrow::array::{ArrayRef, Float32Array, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{SortOptions, cast};
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::{DataFusionError, Result, internal_err, plan_err, project_schema};
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use futures::stream::BoxStream;
use futures::{StreamExt, stream};
use paimon::table::GlobalIndexResult;
use paimon_datafusion::PaimonTableProvider;
use std::sync::Arc;

/// Score column emitted by Paimon's ranked global-index reads.
const PAIMON_SEARCH_SCORE_COLUMN: &str = "__paimon_search_score";

/// Builds the output schema for a ranked Paimon search table provider:
/// declared user columns (without internal `_ROW_ID`) followed by non-null `_score`.
pub(super) fn build_ranked_search_schema(
    inner_provider: &PaimonTableProvider,
    fn_name: &str,
) -> Result<SchemaRef> {
    let table_fields = inner_provider.table().schema().fields();
    let inner_schema = inner_provider.schema();
    let user_field_count = table_fields.len();
    if inner_schema.fields().len() < user_field_count {
        return internal_err!(
            "{fn_name}: provider schema has fewer fields ({}) than table schema ({user_field_count})",
            inner_schema.fields().len()
        );
    }
    let user_fields = &inner_schema.fields()[..user_field_count];
    if user_fields
        .iter()
        .any(|field| field.name() == SEARCH_SCORE_COLUMN)
    {
        return plan_err!(
            "{fn_name}: table already contains reserved column '{SEARCH_SCORE_COLUMN}'"
        );
    }

    let mut fields = Vec::with_capacity(user_field_count + 1);
    fields.extend(user_fields.iter().cloned());
    fields.push(Arc::new(Field::new(
        SEARCH_SCORE_COLUMN,
        ArrowDataType::Float32,
        false,
    )));
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        inner_schema.metadata().clone(),
    )))
}

/// Builds the physical plan for a ranked Paimon search scan, preserving
/// `_score DESC` ordering and short-circuiting outer `LIMIT 0`.
pub(super) fn build_ranked_search_plan(
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
    limit: Option<usize>,
    build_partition: impl FnOnce(SchemaRef) -> Arc<dyn PartitionStream>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let output_schema = project_schema(schema, projection)?;
    if limit == Some(0) {
        return Ok(Arc::new(EmptyExec::new(output_schema)));
    }

    // Rows are emitted best-first. `_score` is non-nullable, so a single ordering
    // satisfies `ORDER BY _score DESC` regardless of the NULLS FIRST/LAST option.
    let ordering = output_schema
        .index_of(SEARCH_SCORE_COLUMN)
        .ok()
        .and_then(|score_idx| {
            LexOrdering::new([PhysicalSortExpr::new(
                Arc::new(PhysicalColumn::new(SEARCH_SCORE_COLUMN, score_idx)),
                SortOptions {
                    descending: true,
                    nulls_first: true,
                },
            )])
        });

    let partition = build_partition(Arc::clone(&output_schema));

    // The outer `LIMIT` is enforced by `StreamingTableExec` itself.
    Ok(Arc::new(StreamingTableExec::try_new(
        output_schema,
        vec![partition],
        None,
        ordering,
        false,
        limit,
    )?))
}

/// Materializes a Paimon `GlobalIndexResult` into a stream matching `output_schema`.
/// Supports both global row-ID hits (row-tracked tables) and primary-key position hits,
/// skipping data file reads when no user columns are projected.
pub(super) async fn materialize_global_index_result(
    result: GlobalIndexResult,
    output_schema: SchemaRef,
    fn_name: &'static str,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let user_columns: Vec<&str> = output_schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .filter(|name| *name != SEARCH_SCORE_COLUMN)
        .collect();

    // No user columns requested (e.g. `COUNT(*)` or `SELECT _score`): the scores
    // carried by the search result are enough, so skip reading data files.
    if user_columns.is_empty() {
        let scores: Vec<f32> = match result.row_ids() {
            Ok(hits) => hits.scores.clone(),
            Err(_) => result
                .positions()
                .map_err(to_datafusion_error)?
                .iter()
                .map(|position| position.score)
                .collect(),
        };
        let scores = RecordBatch::try_from_iter([(
            PAIMON_SEARCH_SCORE_COLUMN,
            Arc::new(Float32Array::from(scores)) as ArrayRef,
        )])?;
        let batch = to_output_batch(&scores, &output_schema, fn_name);
        return Ok(stream::once(async move { batch }).boxed());
    }

    let mut read_builder = result.new_read_builder();
    read_builder.with_projection(&user_columns);
    let batches = read_builder.read().await.map_err(to_datafusion_error)?;
    Ok(batches
        .map(move |batch| {
            to_output_batch(
                &batch.map_err(to_datafusion_error)?,
                &output_schema,
                fn_name,
            )
        })
        .boxed())
}

/// Maps a Paimon search batch to the provider schema: renames the score column to
/// `_score` and casts arrays whose type differs (e.g. `Utf8` vs `Utf8View`).
fn to_output_batch(
    batch: &RecordBatch,
    output_schema: &SchemaRef,
    fn_name: &str,
) -> Result<RecordBatch> {
    let columns = output_schema
        .fields()
        .iter()
        .map(|field| -> Result<ArrayRef> {
            let source_name = if field.name() == SEARCH_SCORE_COLUMN {
                PAIMON_SEARCH_SCORE_COLUMN
            } else {
                field.name().as_str()
            };
            let array = batch.column_by_name(source_name).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "{fn_name}: search result is missing column '{source_name}'"
                ))
            })?;
            if array.data_type() == field.data_type() {
                Ok(Arc::clone(array))
            } else {
                cast(array.as_ref(), field.data_type()).map_err(DataFusionError::from)
            }
        })
        .collect::<Result<Vec<_>>>()?;

    // Preserve the row count for a zero-column projection (e.g. `COUNT(*)`).
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(output_schema), columns, &options)
        .map_err(DataFusionError::from)
}
