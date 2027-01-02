// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Adapted from datafusion-contrib/datafusion-orc 0.9.0, commit
//! 3898e403dea2ea0fcfa7c13d229aaf669b9a5b24: file_source.rs,
//! physical_exec.rs and object_store_reader.rs. Changes add schema adaptation,
//! partition projections, microsecond timestamps and a dedicated I/O runtime.

use super::orc_predicate::{combine_and, predicate_columns, to_orc_predicate};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::parsers::CompressionTypeVariant;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{GetExt, Result, Statistics, internal_err, plan_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::{FileFormat, FileFormatFactory};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileOpenFuture, FileOpener, FileScanConfig, FileSource,
};
use datafusion::datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::DataFusionError;
use datafusion::object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapterFactory,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use orc_rust::ArrowReaderBuilder;
use orc_rust::projection::ProjectionMask;
use orc_rust::reader::AsyncChunkReader;
use orc_rust::schema::TimestampPrecision;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::runtime::Handle;

const ORC_EXTENSION: &str = "orc";

/// Factory that registers the `.orc` file extension with DataFusion's session
/// state and dispatches ORC metadata and data reads onto the dedicated I/O runtime.
#[derive(Debug, Clone)]
pub(crate) struct OrcFormatFactory {
    io_handle: Handle,
}

impl OrcFormatFactory {
    pub(crate) fn new(io_handle: Handle) -> Self {
        Self { io_handle }
    }
}

impl GetExt for OrcFormatFactory {
    fn get_ext(&self) -> String {
        ORC_EXTENSION.to_string()
    }
}

impl FileFormatFactory for OrcFormatFactory {
    fn create(
        &self,
        _state: &dyn Session,
        format_options: &HashMap<String, String>,
    ) -> Result<Arc<dyn FileFormat>> {
        if let Some(compression) = format_options.get("format.compression")
            && !compression.is_empty()
            && !compression.eq_ignore_ascii_case("uncompressed")
        {
            return plan_err!("ORC does not support external file compression ({compression})");
        }
        Ok(Arc::new(OrcFormat::new(self.io_handle.clone())))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        Arc::new(OrcFormat::new(self.io_handle.clone()))
    }
}

/// [`FileFormat`] implementation for reading Apache ORC files via [`OrcSource`].
#[derive(Debug, Clone)]
pub(crate) struct OrcFormat {
    io_handle: Handle,
}

impl OrcFormat {
    pub(crate) fn new(io_handle: Handle) -> Self {
        Self { io_handle }
    }
}

#[async_trait]
impl FileFormat for OrcFormat {
    fn get_ext(&self) -> String {
        ORC_EXTENSION.to_string()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String> {
        match file_compression_type.get_variant() {
            CompressionTypeVariant::UNCOMPRESSED => Ok(self.get_ext()),
            _ => internal_err!("ORC FileFormat does not support external compression"),
        }
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef> {
        let concurrency = state
            .config_options()
            .execution
            .meta_fetch_concurrency
            .get();
        let mut schemas: Vec<_> = futures::stream::iter(objects.iter().cloned())
            .map(|file| {
                let store = Arc::clone(store);
                let io_handle = self.io_handle.clone();
                async move {
                    let location = file.location.clone();
                    let reader = ObjectStoreReader {
                        store,
                        file,
                        io_handle,
                    };
                    let schema = ArrowReaderBuilder::try_new_async(reader)
                        .await
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                        .with_timestamp_precision(TimestampPrecision::Microsecond)
                        .schema();
                    Ok::<_, DataFusionError>((location, schema.as_ref().clone()))
                }
            })
            .buffer_unordered(concurrency)
            .try_collect()
            .await?;

        // Sort by object path so merged field order is deterministic across
        // unordered object store listings.
        schemas.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        let merged = Schema::try_merge(schemas.into_iter().map(|(_, schema)| schema))?;
        Ok(Arc::new(merged))
    }

    async fn infer_stats(
        &self,
        _state: &dyn Session,
        _store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        _object: &ObjectMeta,
    ) -> Result<Statistics> {
        Ok(Statistics::new_unknown(&table_schema))
    }

    async fn create_physical_plan(
        &self,
        _state: &dyn Session,
        conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(DataSourceExec::from_data_source(conf))
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(OrcSource::new(table_schema, self.io_handle.clone()))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct OrcSource {
    metrics: ExecutionPlanMetricsSet,
    batch_size: usize,
    table_schema: TableSchema,
    projection: SplitProjection,
    io_handle: Handle,
    pruning_filters: Vec<Arc<dyn PhysicalExpr>>,
}

impl OrcSource {
    pub(crate) fn new(table_schema: TableSchema, io_handle: Handle) -> Self {
        let projection = SplitProjection::unprojected(&table_schema);
        Self {
            metrics: ExecutionPlanMetricsSet::default(),
            batch_size: 1024,
            table_schema,
            projection,
            io_handle,
            pruning_filters: vec![],
        }
    }

    pub(crate) fn with_pruning_filters(mut self, filters: Vec<Arc<dyn PhysicalExpr>>) -> Self {
        self.pruning_filters = filters;
        self
    }
}

impl FileSource for OrcSource {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.pruning_filters.iter().chain(
                self.projection
                    .source
                    .iter()
                    .map(|projection| &projection.expr),
            ),
            f,
        )
    }

    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let opener = Arc::new(OrcOpener {
            full_logical_file_schema: Arc::clone(self.table_schema.file_schema()),
            pruning_filters: self.pruning_filters.clone(),
            logical_file_schema: Arc::new(
                self.table_schema
                    .file_schema()
                    .project(&self.projection.file_indices)?,
            ),
            batch_size: config.batch_size.unwrap_or(self.batch_size),
            object_store,
            io_handle: self.io_handle.clone(),
            expr_adapter: config
                .expr_adapter_factory
                .clone()
                .unwrap_or_else(|| Arc::new(DefaultPhysicalExprAdapterFactory)),
        });
        ProjectionOpener::try_new(
            self.projection.clone(),
            opener,
            self.table_schema.file_schema(),
        )
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(Self {
            batch_size,
            ..self.clone()
        })
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &str {
        "orc"
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let projection = self.projection.source.try_merge(projection)?;
        let mut source = self.clone();
        source.projection = SplitProjection::new(self.table_schema.file_schema(), &projection);
        Ok(Some(Arc::new(source)))
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        if filters.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![],
            ));
        }
        // ORC predicates only perform inexact stripe/row-index pruning, so keep
        // the parent FilterExec while attaching filters to this source.
        let result = vec![PushedDown::No; filters.len()];
        let mut source = self.clone();
        let mut added = false;
        for filter in filters {
            if !source.pruning_filters.contains(&filter) {
                source.pruning_filters.push(filter);
                added = true;
            }
        }
        if !added {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                result,
            ));
        }
        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(result)
                .with_updated_node(Arc::new(source)),
        )
    }
}

struct OrcOpener {
    full_logical_file_schema: SchemaRef,
    pruning_filters: Vec<Arc<dyn PhysicalExpr>>,
    logical_file_schema: SchemaRef,
    batch_size: usize,
    object_store: Arc<dyn ObjectStore>,
    io_handle: Handle,
    expr_adapter: Arc<dyn PhysicalExprAdapterFactory>,
}

impl FileOpener for OrcOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let object_reader = ObjectStoreReader {
            store: Arc::clone(&self.object_store),
            file: file.object_meta,
            io_handle: self.io_handle.clone(),
        };
        let batch_size = self.batch_size;
        let logical_schema = Arc::clone(&self.logical_file_schema);
        let expr_adapter = Arc::clone(&self.expr_adapter);
        let full_logical_schema = Arc::clone(&self.full_logical_file_schema);
        let pruning_filters = self.pruning_filters.clone();

        Ok(async move {
            let mut builder = ArrowReaderBuilder::try_new_async(object_reader)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .with_batch_size(batch_size)
                .with_timestamp_precision(TimestampPrecision::Microsecond);

            let physical_schema = builder.schema();
            // Pruning expressions use the original table indices, independently
            // of any output projection pushed into this source.
            let predicate = if pruning_filters.is_empty() {
                None
            } else {
                expr_adapter
                    .create(
                        Arc::clone(&full_logical_schema),
                        Arc::clone(&physical_schema),
                    )
                    .ok()
                    .and_then(|adapter| {
                        combine_and(pruning_filters.iter().map(|filter| {
                            to_orc_predicate(
                                filter,
                                &full_logical_schema,
                                &physical_schema,
                                adapter.as_ref(),
                            )
                        }))
                    })
            };
            let projection = ProjectionExprs::from_indices(
                &(0..logical_schema.fields().len()).collect::<Vec<_>>(),
                &logical_schema,
            );
            let adapter =
                expr_adapter.create(Arc::clone(&logical_schema), Arc::clone(&physical_schema))?;
            let mut physical_indices = projection
                .clone()
                .try_map_exprs(|expr| adapter.rewrite(expr))?
                .column_indices();
            if let Some(predicate) = predicate {
                let mut columns = Vec::new();
                predicate_columns(&predicate, &mut columns);
                for column in columns {
                    physical_indices.push(physical_schema.index_of(column)?);
                }
                physical_indices.sort_unstable();
                physical_indices.dedup();
                builder = builder.with_predicate(predicate);
            }
            let root = builder.file_metadata().root_data_type();
            // ORC type IDs include nested children, unlike Arrow field indices.
            let mask = ProjectionMask::roots(
                root,
                physical_indices
                    .into_iter()
                    .map(|index| root.children()[index].data_type().column_index()),
            );
            builder = builder.with_projection(mask);
            if let Some(range) = file.range {
                builder = builder.with_file_byte_range(range.start as usize..range.end as usize);
            }

            // Selecting file columns changes their indices. Adapt again using
            // the selected physical schema, preserving logical order and names.
            let physical_schema = builder.schema();
            let adapter = expr_adapter.create(logical_schema, Arc::clone(&physical_schema))?;
            let projector = projection
                .try_map_exprs(|expr| adapter.rewrite(expr))?
                .make_projector(&physical_schema)?;
            Ok(builder
                .build_async()
                .map(move |batch| {
                    let batch = batch.map_err(|e| DataFusionError::External(Box::new(e)))?;
                    projector.project_batch(&batch)
                })
                .boxed())
        }
        .boxed())
    }
}

struct ObjectStoreReader {
    store: Arc<dyn ObjectStore>,
    file: ObjectMeta,
    io_handle: Handle,
}

impl AsyncChunkReader for ObjectStoreReader {
    fn len(&mut self) -> BoxFuture<'_, std::io::Result<u64>> {
        futures::future::ready(Ok(self.file.size)).boxed()
    }

    fn get_bytes(
        &mut self,
        offset_from_start: u64,
        length: u64,
    ) -> BoxFuture<'_, std::io::Result<Bytes>> {
        let Some(end) = offset_from_start
            .checked_add(length)
            .filter(|end| *end <= self.file.size)
        else {
            return futures::future::ready(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "ORC byte range exceeds file size",
            )))
            .boxed();
        };
        let store = Arc::clone(&self.store);
        let path = self.file.location.clone();
        let task = self.io_handle.spawn(async move {
            store
                .get_range(&path, offset_from_start..end)
                .await
                .map_err(std::io::Error::from)
        });
        async move {
            match task.await {
                Ok(result) => result,
                Err(error) => match error.try_into_panic() {
                    Ok(panic) => std::panic::resume_unwind(panic),
                    Err(error) => Err(std::io::Error::other(error)),
                },
            }
        }
        .boxed()
    }
}

#[cfg(test)]
/// Builds an ORC file without indexes entirely in memory.
pub(crate) fn no_index_predicate_file() -> Vec<u8> {
    use datafusion::arrow::array::{ArrayRef, BooleanArray, Int32Array, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;

    let ids = (0..3000)
        .map(|row| match row {
            1500 => 500,
            row if row % 2 == 0 => 0,
            _ => 1000,
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter([
        ("Id", Arc::new(Int32Array::from(ids.clone())) as ArrayRef),
        (
            "Text",
            Arc::new(StringArray::from_iter_values(ids.iter().map(
                |id| match id {
                    500 => "目标",
                    0 => "一",
                    _ => "龟",
                },
            ))),
        ),
        (
            "Flag",
            Arc::new(BooleanArray::from_iter(
                (0..3000).map(|row| Some(row / 1000 == 1)),
            )),
        ),
        (
            "Payload",
            Arc::new(StringArray::from_iter_values(
                (0..3000).map(|row| format!("row-{}-{}", row / 1000, row % 1000)),
            )),
        ),
        (
            "Nullable",
            Arc::new(BooleanArray::from_iter(
                (0..3000).map(|row| (row / 1000 != 2).then_some(row / 1000 == 1)),
            )),
        ),
    ])
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, batch.schema())
        .try_build()
        .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    assert_eq!(
        ArrowReaderBuilder::try_new(Bytes::from(bytes.clone()))
            .unwrap()
            .file_metadata()
            .row_index_stride(),
        None
    );
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::assert_batches_eq;
    use datafusion::common::ScalarValue;
    use datafusion::common::ToDFSchema;
    use datafusion::datasource::listing::FileRange;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::projection::ProjectionExpr;
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn file_range_and_partition_projection() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as datafusion::arrow::array::ArrayRef,
        )])?;
        let mut bytes = Vec::new();
        let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, batch.schema())
            .with_batch_size(2)
            .with_stripe_byte_size(1)
            .try_build()
            .unwrap();
        writer.write(&batch.slice(0, 2)).unwrap();
        writer.flush_stripe().unwrap();
        writer.write(&batch.slice(2, 2)).unwrap();
        writer.close().unwrap();
        let reader = ArrowReaderBuilder::try_new(Bytes::from(bytes.clone())).unwrap();
        let stripe = &reader.file_metadata().stripe_metadatas()[1];
        let offset = stripe.offset() as i64;
        let store = Arc::new(InMemory::new());
        let path = Path::from("range.orc");
        store.put(&path, bytes.into()).await?;
        let mut file = PartitionedFile::from(store.head(&path).await?);
        file.range = Some(FileRange {
            start: offset,
            end: offset + 1,
        });
        file.partition_values = vec![ScalarValue::from("selected")];
        let ctx = SessionContext::new();
        let url = ObjectStoreUrl::parse("s3://warehouse")?;
        ctx.runtime_env().register_object_store(url.as_ref(), store);
        let table_schema = TableSchema::builder(batch.schema())
            .with_table_partition_cols(vec![Arc::new(Field::new("dt", DataType::Utf8, true))])
            .build();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("orc-io-test")
            .enable_all()
            .build()
            .unwrap();
        let source = Arc::new(OrcSource::new(table_schema, runtime.handle().clone()));
        let source = source
            .try_pushdown_projection(&ProjectionExprs::from_indices(
                &[1, 0],
                source.table_schema().table_schema(),
            ))?
            .unwrap();
        let source = source
            .try_pushdown_projection(&ProjectionExprs::new([
                ProjectionExpr::new(Arc::new(Column::new("dt", 0)), "partition"),
                ProjectionExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("id", 1)),
                        Operator::Plus,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                    )),
                    "next_id",
                ),
            ]))?
            .unwrap();
        let config = FileScanConfigBuilder::new(url, source)
            .with_file_group(FileGroup::new(vec![file]))
            .build();
        let plan = DataSourceExec::from_data_source(config);
        let result = collect(plan, ctx.task_ctx()).await;
        runtime.shutdown_background();
        assert_batches_eq!(
            [
                "+-----------+---------+",
                "| partition | next_id |",
                "+-----------+---------+",
                "| selected  | 4       |",
                "| selected  | 5       |",
                "+-----------+---------+",
            ],
            &result?
        );
        Ok(())
    }

    #[tokio::test]
    async fn reader_uses_known_size_and_propagates_storage_errors() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let path = Path::from("deleted.orc");
        store.put(&path, b"ORC".to_vec().into()).await?;
        let file = store.head(&path).await?;
        store.delete(&path).await?;
        let mut reader = ObjectStoreReader {
            store,
            file,
            io_handle: Handle::current(),
        };
        assert_eq!(reader.len().await.unwrap(), 3);
        assert!(reader.get_bytes(0, 3).await.is_err());
        assert_eq!(
            reader.get_bytes(u64::MAX, 1).await.unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[tokio::test]
    async fn predicates_preserve_rows_without_indexes() -> Result<()> {
        use super::super::case_insensitive_adapter::CaseInsensitivePhysicalExprAdapterFactory;
        use datafusion::arrow::datatypes::Schema;
        use futures::TryStreamExt;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("text", DataType::Utf8, true),
            Field::new("flag", DataType::Boolean, true),
            Field::new("payload", DataType::Utf8, true),
            Field::new("nullable", DataType::Boolean, true),
        ]));
        let df_schema = schema.as_ref().clone().to_dfschema()?;
        let ctx = SessionContext::new();
        let state = ctx.state();
        let url = ObjectStoreUrl::parse("s3://warehouse")?;
        let store = Arc::new(InMemory::new());
        let path = Path::from("predicates.orc");
        store.put(&path, no_index_predicate_file().into()).await?;
        let file = PartitionedFile::from(store.head(&path).await?);
        for filter in [
            None,
            Some("id = 500"),
            Some("text = '目标'"),
            Some("id > 1000"),
            Some("flag = true"),
            Some("flag IS NULL"),
            Some("flag IS NOT NULL"),
            Some("nullable IS NULL"),
            Some("nullable IS NOT NULL"),
            Some("nullable = true"),
            Some("id = 500 AND length(payload) > 0"),
            Some("id = 500 OR length(payload) > 0"),
        ] {
            let filters = filter
                .map(|sql| {
                    state.create_physical_expr(
                        state.create_logical_expr(sql, &df_schema)?,
                        &df_schema,
                    )
                })
                .transpose()?
                .into_iter()
                .collect::<Vec<_>>();
            for projection in [vec![3], vec![]] {
                let source = Arc::new(
                    OrcSource::new(TableSchema::from(Arc::clone(&schema)), Handle::current())
                        .with_pruning_filters(filters.clone()),
                );
                let config = FileScanConfigBuilder::new(url.clone(), source)
                    .with_batch_size(Some(128))
                    .with_projection_indices(Some(projection.clone()))?
                    .with_expr_adapter(Some(Arc::new(CaseInsensitivePhysicalExprAdapterFactory)))
                    .build();
                let opener = config
                    .file_source
                    .create_file_opener(store.clone(), &config, 0)?;
                let batches: Vec<RecordBatch> =
                    opener.open(file.clone())?.await?.try_collect().await?;
                let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                assert_eq!(rows, 3000, "{filter:?}, projection={projection:?}");
                assert!(
                    batches
                        .iter()
                        .all(|batch| batch.num_columns() == projection.len())
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn orc_format_infers_merged_schema_and_rejects_external_compression() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, StringArray, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::TimeUnit;

        let batch1 = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![1_000_000])) as ArrayRef,
            ),
        ])?;
        let batch2 = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![2])) as ArrayRef),
            (
                "note",
                Arc::new(StringArray::from(vec!["hello"])) as ArrayRef,
            ),
        ])?;

        let write_orc = |batch: &RecordBatch| {
            let mut bytes = Vec::new();
            let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, batch.schema())
                .try_build()
                .unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
            bytes
        };

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let p1 = Path::from("a.orc");
        let p2 = Path::from("b.orc");
        store.put(&p1, write_orc(&batch1).into()).await?;
        store.put(&p2, write_orc(&batch2).into()).await?;
        let objects = vec![store.head(&p2).await?, store.head(&p1).await?];

        let ctx = SessionContext::new();
        let factory = OrcFormatFactory::new(Handle::current());
        assert_eq!(factory.get_ext(), "orc");

        // Reject external stream compression such as .orc.gz.
        let mut compressed_opts = HashMap::new();
        compressed_opts.insert("format.compression".to_string(), "gz".to_string());
        let err = factory.create(&ctx.state(), &compressed_opts).unwrap_err();
        assert!(matches!(err, DataFusionError::Plan(_)));

        let format = factory.create(&ctx.state(), &HashMap::new())?;
        let schema = format.infer_schema(&ctx.state(), &store, &objects).await?;
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["id", "ts", "note"]);
        assert_eq!(
            schema.field_with_name("ts")?.data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        Ok(())
    }

    #[tokio::test]
    async fn orc_source_try_pushdown_filters_deduplicates_and_keeps_parent_filter() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let source = OrcSource::new(TableSchema::from(schema), Handle::current());
        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let config = ConfigOptions::new();

        let pushed = source.try_pushdown_filters(vec![Arc::clone(&filter)], &config)?;
        assert!(matches!(pushed.filters.as_slice(), [PushedDown::No]));
        let updated = pushed.updated_node.expect("expected updated OrcSource");

        // Pushing the same filter again is a no-op with no updated node.
        let pushed_again = updated.try_pushdown_filters(vec![filter], &config)?;
        assert!(matches!(pushed_again.filters.as_slice(), [PushedDown::No]));
        assert!(pushed_again.updated_node.is_none());
        Ok(())
    }
}
