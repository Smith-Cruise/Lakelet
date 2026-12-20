use super::{LakeletPaimonTableProvider, to_datafusion_error};
use crate::catalog::{FULL_TEXT_SCORE_COLUMN, FullTextSearchRequest};
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Float32Array, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{SortOptions, cast};
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result, internal_err, plan_err, project_schema};
use datafusion::datasource::TableType;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use paimon::spec::DataType;
use paimon::table::Table;
use std::sync::Arc;

/// Score column emitted by Paimon's ranked global-index reads.
const PAIMON_SEARCH_SCORE_COLUMN: &str = "__paimon_search_score";

#[derive(Debug)]
pub(crate) struct PaimonFullTextSearchTableProvider {
    table: Table,
    schema: SchemaRef,
    column_name: String,
    query: String,
    limit: usize,
}

impl PaimonFullTextSearchTableProvider {
    pub(crate) fn try_new(
        provider: &LakeletPaimonTableProvider,
        request: FullTextSearchRequest,
    ) -> Result<Self> {
        let inner_provider = provider.inner_provider();
        let table = inner_provider.table().clone();
        let table_fields = table.schema().fields();
        let target_field = table_fields
            .iter()
            .find(|field| field.name() == request.column)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "full_text_search: column '{}' does not exist",
                    request.column
                ))
            })?;
        if !matches!(
            target_field.data_type(),
            DataType::Char(_) | DataType::VarChar(_)
        ) {
            return plan_err!(
                "full_text_search: column '{}' must be a string column, got {}",
                request.column,
                target_field.data_type()
            );
        }

        // `PaimonTableProvider::schema()` appends `_ROW_ID` for data-evolution tables.
        // Keep only the declared user fields and append the engine-neutral `_score` column.
        let inner_schema = inner_provider.schema();
        let user_field_count = table_fields.len();
        if inner_schema.fields().len() < user_field_count {
            return internal_err!(
                "full_text_search: provider schema has fewer fields ({}) than table schema ({user_field_count})",
                inner_schema.fields().len()
            );
        }
        let user_fields = &inner_schema.fields()[..user_field_count];
        if user_fields
            .iter()
            .any(|field| field.name() == FULL_TEXT_SCORE_COLUMN)
        {
            return plan_err!(
                "full_text_search: table already contains reserved column '{FULL_TEXT_SCORE_COLUMN}'"
            );
        }

        let mut fields = Vec::with_capacity(user_field_count + 1);
        fields.extend(user_fields.iter().cloned());
        fields.push(Arc::new(Field::new(
            FULL_TEXT_SCORE_COLUMN,
            ArrowDataType::Float32,
            false,
        )));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            inner_schema.metadata().clone(),
        ));

        Ok(Self {
            table,
            schema,
            column_name: request.column,
            query: request.query,
            limit: request.limit,
        })
    }
}

#[async_trait]
impl TableProvider for PaimonFullTextSearchTableProvider {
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
        let output_schema = project_schema(&self.schema, projection)?;
        if limit == Some(0) {
            return Ok(Arc::new(EmptyExec::new(output_schema)));
        }

        // Rows are emitted best-first. `_score` is non-nullable, so a single ordering
        // satisfies `ORDER BY _score DESC` regardless of the NULLS FIRST/LAST option.
        let ordering = output_schema
            .index_of(FULL_TEXT_SCORE_COLUMN)
            .ok()
            .and_then(|score_idx| {
                LexOrdering::new([PhysicalSortExpr::new(
                    Arc::new(PhysicalColumn::new(FULL_TEXT_SCORE_COLUMN, score_idx)),
                    SortOptions {
                        descending: true,
                        nulls_first: true,
                    },
                )])
            });

        let partition: Arc<dyn PartitionStream> = Arc::new(PaimonFullTextSearchPartition {
            table: self.table.clone(),
            column_name: self.column_name.clone(),
            query: self.query.clone(),
            limit: self.limit,
            output_schema: Arc::clone(&output_schema),
        });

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
}

#[derive(Debug, Clone)]
struct PaimonFullTextSearchPartition {
    table: Table,
    column_name: String,
    query: String,
    /// Table function `limit` parameter; drives the index Top-K.
    limit: usize,
    output_schema: SchemaRef,
}

impl PartitionStream for PaimonFullTextSearchPartition {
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

impl PaimonFullTextSearchPartition {
    /// Runs the search and returns ranked rows. Paimon's `GlobalIndexResult` reader
    /// materializes both global row-ID hits (row-tracked tables) and primary-key
    /// position hits in relevance order, with the score in `__paimon_search_score`.
    async fn search(self) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut builder = self.table.new_full_text_search_builder();
        builder
            .with_text_column(&self.column_name)
            .with_query_text(&self.query)
            .with_limit(self.limit);
        let result = builder.execute().await.map_err(to_datafusion_error)?;

        let output_schema = self.output_schema;
        let user_columns: Vec<&str> = output_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .filter(|name| *name != FULL_TEXT_SCORE_COLUMN)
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
            let batch = to_output_batch(&scores, &output_schema);
            return Ok(stream::once(async move { batch }).boxed());
        }

        let mut read_builder = result.new_read_builder();
        read_builder.with_projection(&user_columns);
        let batches = read_builder.read().await.map_err(to_datafusion_error)?;
        Ok(batches
            .map(move |batch| to_output_batch(&batch.map_err(to_datafusion_error)?, &output_schema))
            .boxed())
    }
}

/// Maps a Paimon search batch to the provider schema: renames the score column to
/// `_score` and casts arrays whose type differs (e.g. `Utf8` vs `Utf8View`).
fn to_output_batch(batch: &RecordBatch, output_schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = output_schema
        .fields()
        .iter()
        .map(|field| -> Result<ArrayRef> {
            let source_name = if field.name() == FULL_TEXT_SCORE_COLUMN {
                PAIMON_SEARCH_SCORE_COLUMN
            } else {
                field.name().as_str()
            };
            let array = batch.column_by_name(source_name).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "full_text_search: search result is missing column '{source_name}'"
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
    async fn test_paimon_full_text_search() {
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

        // 1. Data-evolution append table with full-text index (English + Chinese + NULL).
        session
            .sql(
                "CREATE TABLE articles_de (
                    id INT,
                    title VARCHAR,
                    content VARCHAR,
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
                "INSERT INTO articles_de (id, title, content, dt) VALUES
                    (1, 'Rust Guide', 'rust rust rust data lake engine built with datafusion', '2026-01-01'),
                    (2, 'Lake Intro', 'apache paimon data lake storage format', '2026-01-01'),
                    (3, 'Rust Basics', 'rust query engine overview', '2026-01-02'),
                    (4, 'Chinese Doc', '湖仓一体倒排索引支持全文检索与向量检索', '2026-01-02'),
                    (5, 'Empty Body', NULL, '2026-01-02')",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        session
            .sql(
                "CALL paimon.create_global_index(
                    table => 'articles_de',
                    index_column => 'content',
                    index_type => 'full-text',
                    options => 'full-text.tokenizer=jieba'
                )",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let index_types = query_rows(
            &session,
            "SELECT DISTINCT index_type FROM articles_de$table_indexes",
        )
        .await;
        assert_eq!(index_types, vec![vec![Some("full-text".to_string())]]);

        // Verify schema (no hidden _ROW_ID column, non-null Float32 _score at the end)
        // and BM25 descending order across 1-part, 2-part, 3-part, and uppercase invocations.
        for sql in [
            "SELECT * FROM full_text_search('articles_de', 'content', 'rust', 10)",
            "SELECT * FROM full_text_search('db1.articles_de', 'content', 'rust', 10)",
            "SELECT * FROM FULL_TEXT_SEARCH('paimon_fs_1.db1.articles_de', 'content', 'rust', 10)",
        ] {
            let df = session.sql(sql).await.unwrap();
            let schema = df.schema().as_arrow().clone();
            let field_names: Vec<&str> =
                schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(field_names, vec!["id", "title", "content", "dt", "_score"]);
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
                    .column(4)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    ids.push(id_col.value(row));
                    scores.push(score_col.value(row));
                }
            }
            assert_eq!(ids, vec![1, 3], "unexpected ranking for `{sql}`");
            assert!(scores[0] > 0.0 && scores[1] > 0.0);
            assert!(scores[0] >= scores[1]);
        }

        // Chinese tokenization via jieba.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id, title FROM full_text_search('articles_de', 'content', '倒排索引', 5)"
            )
            .await,
            vec![vec![Some("4".into()), Some("Chinese Doc".into())]]
        );

        // ORDER BY _score DESC must not insert a redundant SortExec.
        let explain_rows = query_rows(
            &session,
            "EXPLAIN SELECT id, _score FROM full_text_search('articles_de', 'content', 'rust', 10) ORDER BY _score DESC",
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
                "SELECT COUNT(*) FROM full_text_search('articles_de', 'content', 'rust', 10)"
            )
            .await,
            vec![vec![Some("2".into())]]
        );
        let score_only_batches = session
            .sql("SELECT _score FROM full_text_search('articles_de', 'content', 'rust', 10)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let score_only_count: usize = score_only_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(score_only_count, 2);

        // Partition, scalar, and _score WHERE filters plus outer LIMIT truncation.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM full_text_search('articles_de', 'content', 'rust', 10) WHERE dt = '2026-01-02'"
            )
            .await,
            vec![vec![Some("3".into())]]
        );
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM full_text_search('articles_de', 'content', 'rust', 10) WHERE id = 3"
            )
            .await,
            vec![vec![Some("3".into())]]
        );
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM full_text_search('articles_de', 'content', 'rust', 10) WHERE _score > 0.0 LIMIT 1"
            )
            .await,
            vec![vec![Some("1".into())]]
        );

        // CTE and JOIN integration.
        assert_eq!(
            query_rows(
                &session,
                "WITH hits AS (
                    SELECT id, _score FROM full_text_search('articles_de', 'content', 'rust', 5)
                )
                SELECT h.id, a.title
                FROM hits h
                JOIN articles_de a ON h.id = a.id
                ORDER BY h._score DESC"
            )
            .await,
            vec![
                vec![Some("1".into()), Some("Rust Guide".into())],
                vec![Some("3".into()), Some("Rust Basics".into())],
            ]
        );

        // JSON DSL query passthrough (phrase query).
        assert_eq!(
            query_rows(
                &session,
                r#"SELECT id FROM full_text_search('articles_de', 'content', '{"phrase":{"query":"data lake"}}', 10) ORDER BY id"#,
            )
            .await,
            vec![vec![Some("1".into())], vec![Some("2".into())]]
        );

        // No-match query returns 0 rows with valid schema.
        let empty_df = session
            .sql("SELECT id, _score FROM full_text_search('articles_de', 'content', 'nonexistenttermxyz', 5)")
            .await
            .unwrap();
        assert_eq!(
            empty_df
                .schema()
                .as_arrow()
                .field_with_name("_score")
                .unwrap()
                .data_type(),
            &ArrowDataType::Float32
        );
        let empty_batches = empty_df.collect().await.unwrap();
        assert_eq!(empty_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);

        // Column validation errors.
        let err = session
            .sql("SELECT * FROM full_text_search('articles_de', 'no_such_col', 'rust', 5)")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("does not exist"), "got: {err}");

        let err = session
            .sql("SELECT * FROM full_text_search('articles_de', 'id', 'rust', 5)")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("must be a string column"),
            "got: {err}"
        );

        // Drop global index cleanly.
        session
            .sql(
                "CALL paimon.drop_global_index(
                    table => 'articles_de',
                    index_column => 'content',
                    index_type => 'full-text'
                )",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(
            query_rows(&session, "SELECT * FROM articles_de$table_indexes")
                .await
                .is_empty()
        );

        // 2. Standard row-tracked append table (data-evolution.enabled = false) where
        // a single Parquet file contains both matching and non-matching rows.
        session
            .sql(
                "CREATE TABLE articles_rt (
                    id INT,
                    content VARCHAR,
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
                "INSERT INTO articles_rt VALUES
                    (10, 'unrelated weather report', '2026-01-01'),
                    (20, 'lakelet rust query engine', '2026-01-01'),
                    (30, 'rust rust rust full text search', '2026-01-01'),
                    (40, 'another unrelated note', '2026-01-01')",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        session
            .sql(
                "CALL paimon.create_global_index(
                    table => 'articles_rt',
                    index_column => 'content',
                    index_type => 'full-text'
                )",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let rt_batches = session
            .sql("SELECT id, content, _score FROM full_text_search('articles_rt', 'content', 'rust', 2)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rt_ids = Vec::new();
        let mut rt_contents = Vec::new();
        let mut rt_scores = Vec::new();
        for batch in &rt_batches {
            let id_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let content_col = batch.column(1);
            let score_col = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rt_ids.push(id_col.value(row));
                rt_contents.push(array_value_to_string(content_col.as_ref(), row).unwrap());
                rt_scores.push(score_col.value(row));
            }
        }
        assert_eq!(rt_ids, vec![30, 20]);
        assert_eq!(
            rt_contents,
            vec![
                "rust rust rust full text search".to_string(),
                "lakelet rust query engine".to_string(),
            ]
        );
        assert!(rt_scores[0] >= rt_scores[1] && rt_scores[1] > 0.0);

        // Limit=1 subset read from the same Parquet file must also succeed.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM full_text_search('articles_rt', 'content', 'rust', 1)"
            )
            .await,
            vec![vec![Some("30".into())]]
        );

        // Scalar WHERE filter on a standard row-tracked table.
        assert_eq!(
            query_rows(
                &session,
                "SELECT id FROM full_text_search('articles_rt', 'content', 'rust', 10) WHERE id = 20"
            )
            .await,
            vec![vec![Some("20".into())]]
        );

        // 3. Table declaring a column named `_score` is rejected at plan time.
        session
            .sql(
                "CREATE TABLE reserved_score (
                    id INT,
                    content VARCHAR,
                    _score FLOAT
                ) WITH (
                    'row-tracking.enabled' = 'true',
                    'bucket' = '-1'
                )",
            )
            .await
            .unwrap();
        let err = session
            .sql("SELECT * FROM full_text_search('reserved_score', 'content', 'rust', 5)")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("_score"),
            "expected _score conflict error, got: {err}"
        );
    }
}
