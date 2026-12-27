use super::super::{LakeletPaimonTableProvider, to_datafusion_error};
use super::global_index_utils::{
    build_ranked_search_plan, build_ranked_search_schema, materialize_global_index_result,
};
use crate::catalog::VectorSearchRequest;
use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::datasource::TableType;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use futures::stream::BoxStream;
use futures::{TryStreamExt, stream};
use paimon::spec::DataType;
use paimon::table::Table;
use std::sync::Arc;

const VECTOR_SEARCH_FN_NAME: &str = "vector_search";

#[derive(Debug)]
pub(crate) struct PaimonVectorSearchTableProvider {
    table: Table,
    schema: SchemaRef,
    column_name: String,
    query_vector: Vec<f32>,
    limit: usize,
}

impl PaimonVectorSearchTableProvider {
    pub(crate) fn try_new(
        provider: &LakeletPaimonTableProvider,
        request: VectorSearchRequest,
    ) -> Result<Self> {
        let inner_provider = provider.inner_provider();
        let table = inner_provider.table().clone();
        let table_fields = table.schema().fields();
        let target_field = table_fields
            .iter()
            .find(|field| field.name() == request.column)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "{VECTOR_SEARCH_FN_NAME}: column '{}' does not exist",
                    request.column
                ))
            })?;
        match target_field.data_type() {
            DataType::Array(array) if matches!(array.element_type(), DataType::Float(_)) => {}
            DataType::Vector(vector) if matches!(vector.element_type(), DataType::Float(_)) => {
                let expected = vector.length() as usize;
                if request.query.len() != expected {
                    return plan_err!(
                        "{VECTOR_SEARCH_FN_NAME}: query_vector dimension {} does not match column '{}' dimension {expected}",
                        request.query.len(),
                        request.column
                    );
                }
            }
            other => {
                return plan_err!(
                    "{VECTOR_SEARCH_FN_NAME}: column '{}' must be a FLOAT array or vector column, got {other}",
                    request.column
                );
            }
        }

        let schema = build_ranked_search_schema(inner_provider, VECTOR_SEARCH_FN_NAME)?;

        Ok(Self {
            table,
            schema,
            column_name: request.column,
            query_vector: request.query,
            limit: request.limit,
        })
    }
}

#[async_trait]
impl TableProvider for PaimonVectorSearchTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        build_ranked_search_plan(&self.schema, projection, limit, |output_schema| {
            Arc::new(PaimonVectorSearchPartition {
                table: self.table.clone(),
                column_name: self.column_name.clone(),
                query_vector: self.query_vector.clone(),
                limit: self.limit,
                output_schema,
            })
        })
    }
}

#[derive(Debug, Clone)]
struct PaimonVectorSearchPartition {
    table: Table,
    column_name: String,
    query_vector: Vec<f32>,
    /// Table function `limit` parameter; drives the index Top-K.
    limit: usize,
    output_schema: SchemaRef,
}

impl PartitionStream for PaimonVectorSearchPartition {
    fn schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let partition = self.clone();
        let stream = stream::once(partition.search()).try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            stream,
        ))
    }
}

impl PaimonVectorSearchPartition {
    /// Runs the vector search and returns ranked rows with the score in `_score`.
    async fn search(self) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut builder = self.table.new_vector_search_builder();
        builder
            .with_vector_column(&self.column_name)
            .with_query_vector(self.query_vector)
            .with_limit(self.limit);
        let result = builder.execute().await.map_err(to_datafusion_error)?;
        materialize_global_index_result(result, self.output_schema, VECTOR_SEARCH_FN_NAME).await
    }
}

#[cfg(test)]
mod tests {
    use crate::catalog::paimon_fs::{PaimonFSCatalog, PaimonFSCatalogConfig};
    use crate::catalog::{LakeletCatalogProvider, LakeletCatalogProviderList};
    use crate::context::LakeletContext;
    use crate::sql::session::ExtendedSessionContext;
    use datafusion::arrow::array::{Float32Array, Int32Array};
    use datafusion::arrow::datatypes::DataType as ArrowDataType;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use lakelet_storage::storage::Storage;
    use std::collections::HashMap;
    use std::sync::Arc;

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

    #[tokio::test]
    async fn test_paimon_vector_search() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let config = PaimonFSCatalogConfig {
            name: "paimon_fs_1".to_string(),
            warehouse: temp_dir.path().to_str().unwrap().to_string(),
            storage: Storage::default(),
        };

        let lakelet_context = Arc::new(LakeletContext::default());
        let catalog =
            Arc::new(PaimonFSCatalog::try_new(lakelet_context.clone(), Arc::new(config)).unwrap());
        let session = ExtendedSessionContext::new(
            Arc::new(LakeletCatalogProviderList::from_catalogs(HashMap::from([
                (
                    "paimon_fs_1".into(),
                    catalog.clone() as Arc<dyn LakeletCatalogProvider>,
                ),
            ]))),
            lakelet_context,
            Arc::new(RuntimeEnv::default()),
        );
        session.sql("USE CATALOG paimon_fs_1").await.unwrap();
        session.sql("CREATE SCHEMA db1").await.unwrap();
        session.sql("USE db1").await.unwrap();

        // 1. Data-evolution partitioned table with ARRAY<FLOAT> column (including NULL vector).
        session
            .sql(
                "CREATE TABLE docs_de (
                    id INT,
                    title VARCHAR,
                    embedding ARRAY<FLOAT>,
                    extra ARRAY<DOUBLE>,
                    dt VARCHAR
                ) PARTITIONED BY (dt)
                WITH (
                    'row-tracking.enabled' = 'true',
                    'data-evolution.enabled' = 'true',
                    'bucket' = '-1'
                )",
            )
            .await
            .unwrap();
        session
            .sql(
                "INSERT INTO docs_de (id, title, embedding, extra, dt) VALUES
                    (1, 'X Axis', [1.0, 0.0, 0.0], [1.0, 0.0], '2026-01-01'),
                    (2, 'Near X', [0.8, 0.2, 0.0], [0.8, 0.2], '2026-01-01'),
                    (3, 'Y Axis', [0.0, 1.0, 0.0], [0.0, 1.0], '2026-01-02'),
                    (4, 'Neg X', [-1.0, 0.0, 0.0], [-1.0, 0.0], '2026-01-02'),
                    (5, 'Empty Vec', NULL, NULL, '2026-01-02')",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        session
            .sql(
                "CALL paimon.create_global_index(
                    table => 'docs_de',
                    index_column => 'embedding',
                    index_type => 'ivf-flat',
                    options => 'ivf-flat.dimension=3,ivf-flat.distance.metric=l2'
                )",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let index_types = query_rows(
            &session,
            "SELECT DISTINCT index_type FROM docs_de$table_indexes",
        )
        .await;
        assert_eq!(index_types, vec![vec![Some("ivf-flat".to_string())]]);

        // Verify schema (no hidden _ROW_ID column, non-null Float32 _score at the end)
        // and similarity descending order across 1-part, 2-part, 3-part, uppercase,
        // bracket array, ARRAY[...], and make_array(...) forms.
        for sql in [
            "SELECT * FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 3)",
            "SELECT * FROM vector_search('db1.docs_de', 'embedding', ARRAY[1, 0, 0], 3)",
            "SELECT * FROM vector_search('docs_de', 'embedding', [CAST(1.9 AS INT), 0, 0], 3)",
            "SELECT * FROM VECTOR_SEARCH('paimon_fs_1.db1.docs_de', 'embedding', make_array(1.0, 0.0, 0.0), 3)",
        ] {
            let df = session.sql(sql).await.unwrap();
            let schema = df.schema().as_arrow().clone();
            let field_names: Vec<&str> =
                schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(
                field_names,
                vec!["id", "title", "embedding", "extra", "dt", "_score"]
            );
            let score_field = schema.field_with_name("_score").unwrap();
            assert_eq!(score_field.data_type(), &ArrowDataType::Float32);
            assert!(!score_field.is_nullable());

            let batches = df.collect().await.unwrap();
            let mut ids = Vec::new();
            let mut scores = Vec::new();
            for batch in &batches {
                let id_col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let score_col = batch
                    .column(5)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    ids.push(id_col.value(row));
                    scores.push(score_col.value(row));
                }
            }
            assert_eq!(ids, vec![1, 2, 3], "unexpected ranking for `{sql}`");
            assert!(scores[0] >= scores[1] && scores[1] >= scores[2]);
            assert!(
                (scores[0] - 1.0).abs() < 1e-4,
                "exact L2 match score: {}",
                scores[0]
            );
        }

        // Negative vector elements match id=4 first.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id, title FROM vector_search('docs_de', 'embedding', [-1.0, 0.0, 0.0], 1)"
            )
            .await,
            vec![vec![Some("4".into()), Some("Neg X".into())]]
        );

        // ORDER BY _score DESC must not insert a redundant SortExec.
        let explain_rows = query_rows(
            &session,
            "EXPLAIN SELECT id, _score FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 3) ORDER BY _score DESC",
        )
        .await;
        let physical_plan = explain_rows
            .iter()
            .filter_map(|row| {
                (row.first().and_then(Option::as_deref) == Some("physical_plan"))
                    .then(|| row.get(1).and_then(Option::as_deref))
                    .flatten()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            physical_plan.contains("StreamingTableExec"),
            "expected StreamingTableExec in physical plan:\n{physical_plan}"
        );
        assert!(
            !physical_plan.contains("SortExec"),
            "unexpected SortExec in physical plan:\n{physical_plan}"
        );

        // Zero-user-column fast path (COUNT(*) and SELECT _score).
        assert_eq!(
            query_rows(
                &session,
                "SELECT COUNT(*) FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 3)"
            )
            .await,
            vec![vec![Some("3".into())]]
        );
        let score_only_batches = session
            .sql("SELECT _score FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 3)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let score_only_count: usize = score_only_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(score_only_count, 3);

        // Partition, scalar, and _score WHERE filters plus outer LIMIT truncation.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 4) WHERE dt = '2026-01-02'"
            )
            .await,
            vec![vec![Some("3".into())], vec![Some("4".into())]]
        );
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 4) WHERE id = 2"
            )
            .await,
            vec![vec![Some("2".into())]]
        );
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 4) WHERE _score > 0.5 LIMIT 1"
            )
            .await,
            vec![vec![Some("1".into())]]
        );

        // CTE and JOIN integration.
        assert_eq!(
            query_rows(
                &session,
                "WITH hits AS (
                    SELECT id, _score FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 2)
                )
                SELECT h.id, d.title
                FROM hits h
                JOIN docs_de d ON h.id = d.id
                ORDER BY h._score DESC"
            )
            .await,
            vec![
                vec![Some("1".into()), Some("X Axis".into())],
                vec![Some("2".into()), Some("Near X".into())],
            ]
        );

        // Column validation and query dimension mismatch errors.
        let err = session
            .sql("SELECT * FROM vector_search('docs_de', 'no_such_col', [1.0, 0.0, 0.0], 3)")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("does not exist"), "got: {err}");

        for col in ["id", "title", "extra"] {
            let err = session
                .sql(&format!(
                    "SELECT * FROM vector_search('docs_de', '{col}', [1.0, 0.0, 0.0], 3)"
                ))
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("must be a FLOAT array or vector column"),
                "unexpected error for column `{col}`: {err}"
            );
        }

        let dim_err = session
            .sql("SELECT id FROM vector_search('docs_de', 'embedding', [1.0, 0.0], 3)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(
            dim_err
                .to_string()
                .to_ascii_lowercase()
                .contains("dimension"),
            "expected dimension mismatch error, got: {dim_err}"
        );

        // Drop ivf-flat index and verify diskann index with cosine metric.
        session
            .sql(
                "CALL paimon.drop_global_index(
                    table => 'docs_de',
                    index_column => 'embedding',
                    index_type => 'ivf-flat'
                )",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(
            query_rows(&session, "SELECT * FROM docs_de$table_indexes")
                .await
                .is_empty()
        );

        session
            .sql(
                "CALL paimon.create_global_index(
                    table => 'docs_de',
                    index_column => 'embedding',
                    index_type => 'diskann',
                    options => 'diskann.dimension=3,diskann.distance.metric=cosine,diskann.pq.bits=4,diskann.pq.m=1'
                )",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            query_rows(
                &session,
                "SELECT DISTINCT index_type FROM docs_de$table_indexes"
            )
            .await,
            vec![vec![Some("diskann".to_string())]]
        );
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM vector_search('docs_de', 'embedding', [1.0, 0.0, 0.0], 2)"
            )
            .await,
            vec![vec![Some("1".into())], vec![Some("2".into())]]
        );

        // 2. Standard row-tracked append table (data-evolution.enabled = false) where
        // a single Parquet file contains both top-k and non-top-k rows.
        session
            .sql(
                "CREATE TABLE docs_rt (
                    id INT,
                    label VARCHAR,
                    embedding ARRAY<FLOAT>,
                    dt VARCHAR
                ) PARTITIONED BY (dt)
                WITH (
                    'row-tracking.enabled' = 'true',
                    'bucket' = '-1'
                )",
            )
            .await
            .unwrap();
        session
            .sql(
                "INSERT INTO docs_rt VALUES
                    (10, 'far', [-1.0, 0.0], '2026-01-01'),
                    (20, 'mid', [0.7, 0.3], '2026-01-01'),
                    (30, 'exact', [1.0, 0.0], '2026-01-01'),
                    (40, 'ortho', [0.0, 1.0], '2026-01-01')",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .sql(
                "CALL paimon.create_global_index(
                    table => 'docs_rt',
                    index_column => 'embedding',
                    index_type => 'ivf-flat',
                    options => 'ivf-flat.dimension=2,ivf-flat.nlist=1,ivf-flat.distance.metric=l2'
                )",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rt_batches = session
            .sql("SELECT id, label, _score FROM vector_search('docs_rt', 'embedding', [1.0, 0.0], 2)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rt_ids = Vec::new();
        let mut rt_labels = Vec::new();
        let mut rt_scores = Vec::new();
        for batch in &rt_batches {
            let id_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let label_col = batch.column(1);
            let score_col = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rt_ids.push(id_col.value(row));
                rt_labels.push(array_value_to_string(label_col.as_ref(), row).unwrap());
                rt_scores.push(score_col.value(row));
            }
        }
        assert_eq!(rt_ids, vec![30, 20]);
        assert_eq!(rt_labels, vec!["exact".to_string(), "mid".to_string()]);
        assert!(rt_scores[0] >= rt_scores[1] && rt_scores[1] > 0.0);

        // Limit=1 subset read from the same Parquet file must also succeed.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM vector_search('docs_rt', 'embedding', [1.0, 0.0], 1)"
            )
            .await,
            vec![vec![Some("30".into())]]
        );

        // Scalar WHERE filter on a standard row-tracked table.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM vector_search('docs_rt', 'embedding', [1.0, 0.0], 4) WHERE id = 20"
            )
            .await,
            vec![vec![Some("20".into())]]
        );

        // 3. Table declaring a column named `_score` is rejected at plan time.
        session
            .sql(
                "CREATE TABLE reserved_vec_score (
                    id INT,
                    embedding ARRAY<FLOAT>,
                    _score FLOAT
                ) WITH (
                    'row-tracking.enabled' = 'true',
                    'bucket' = '-1'
                )",
            )
            .await
            .unwrap();
        let err = session
            .sql("SELECT * FROM vector_search('reserved_vec_score', 'embedding', [1.0, 0.0], 5)")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("_score"),
            "expected _score conflict error, got: {err}"
        );
    }
}
