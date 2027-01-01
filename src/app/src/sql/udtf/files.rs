use super::extract_string_literal;
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{
    DataFusionError, Result, TableReference, internal_datafusion_err, plan_datafusion_err, plan_err,
};
use datafusion::datasource::listing::{
    ListingTable, ListingTableConfig, ListingTableConfigExt, ListingTableUrl,
};
use datafusion::execution::cache::TableScopedPath;
use datafusion::execution::context::SessionState;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

pub(crate) const FILES_UDTF_NAME: &str = "files";
pub(super) const EXPECTED_ARG_COUNT: usize = 1;

const GLOB_START_CHARS: [char; 3] = ['?', '*', '['];

/// Table-valued function implementing `files(path)`.
///
/// `ExtendedSessionContext::plan_statement` asynchronously infers file format,
/// partitions, and schema for every `files(...)` invocation before synchronous
/// SQL planning, populating `providers` for the active statement.
#[derive(Debug, Default)]
pub(crate) struct FilesTableFunction {
    providers: HashMap<String, Arc<dyn TableProvider>>,
}

impl FilesTableFunction {
    pub(crate) fn new(providers: HashMap<String, Arc<dyn TableProvider>>) -> Self {
        Self { providers }
    }
}

impl TableFunctionImpl for FilesTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if exprs.len() != EXPECTED_ARG_COUNT {
            return plan_err!(
                "{FILES_UDTF_NAME} requires {EXPECTED_ARG_COUNT} argument: (path), got {}",
                exprs.len()
            );
        }

        let path = extract_string_literal(FILES_UDTF_NAME, &exprs[0], "path")?;
        if path.trim().is_empty() {
            return plan_err!("{FILES_UDTF_NAME}: path must not be empty");
        }

        self.providers.get(&path).cloned().ok_or_else(|| {
            internal_datafusion_err!(
                "{FILES_UDTF_NAME}: path '{path}' was not pre-resolved in session"
            )
        })
    }
}

/// Resolves a local path, directory, glob pattern, or object-store URL into a
/// [`ListingTable`] backed by the session's registered `ObjectStoreRegistry`
/// and `FileFormatFactory` table.
pub(crate) async fn resolve_files_table(
    state: &SessionState,
    raw_path: &str,
) -> Result<Arc<dyn TableProvider>> {
    let table_url = parse_listing_table_url(raw_path)?;
    // The listing cache key otherwise contains only the bucket-relative prefix.
    // Refresh it before inference so the scan can reuse this query's listing.
    let table_ref = TableReference::bare(table_url.as_str());
    let table_url = table_url.with_table_ref(table_ref);
    if let Some(cache) = state.runtime_env().cache_manager.get_list_files_cache() {
        cache.remove(&TableScopedPath {
            table: table_url.get_table_ref().clone(),
            path: table_url.prefix().clone(),
        });
    }
    let config = ListingTableConfig::new(table_url)
        .infer_options(state)
        .await
        .map_err(|err| match err {
            DataFusionError::Plan(_) | DataFusionError::NotImplemented(_) => err,
            other => plan_datafusion_err!("{FILES_UDTF_NAME}: {other}"),
        })?
        .infer_partitions_from_path(state)
        .await?
        .infer_schema(state)
        .await?;
    Ok(Arc::new(ListingTable::try_new(config)?))
}

/// Parses `raw_path` into a [`ListingTableUrl`], additionally splitting glob
/// expressions for URLs that include an explicit scheme (e.g. `s3://bucket/dir/*.orc`
/// or `file:///tmp/*.parquet`), which DataFusion's `ListingTableUrl::parse`
/// only performs for scheme-less local paths.
fn parse_listing_table_url(raw_path: &str) -> Result<ListingTableUrl> {
    if !Path::new(raw_path).is_absolute()
        && let Some((scheme, rest)) = raw_path.split_once("://")
    {
        let path_start = if rest.starts_with('/') {
            // file:///... has an empty authority followed by the root slash.
            Some(scheme.len() + 3)
        } else {
            rest.find('/').map(|idx| scheme.len() + 3 + idx)
        };

        if let Some(path_start) = path_start {
            let url_path = &raw_path[path_start..];
            if let Some(rel_glob_idx) = url_path.find(|c| GLOB_START_CHARS.contains(&c)) {
                let glob_pos = path_start + rel_glob_idx;
                let last_slash = raw_path[path_start..glob_pos].rfind('/').ok_or_else(|| {
                    plan_datafusion_err!("{FILES_UDTF_NAME}: invalid glob path '{raw_path}'")
                })?;
                let split_pos = path_start + last_slash + 1;
                let base_url = &raw_path[..split_pos];
                let glob_pattern = &raw_path[split_pos..];
                return ListingTableUrl::parse(base_url)
                    .and_then(|url| url.with_glob(glob_pattern))
                    .map_err(|err| {
                        plan_datafusion_err!("{FILES_UDTF_NAME}: invalid path '{raw_path}': {err}")
                    });
            }
        }
    }

    ListingTableUrl::parse(raw_path)
        .map_err(|err| plan_datafusion_err!("{FILES_UDTF_NAME}: invalid path '{raw_path}': {err}"))
}

#[cfg(test)]
mod tests {
    use crate::sql::session::ExtendedSessionContext;
    use datafusion::arrow::array::{ArrayRef, Int32Array, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::assert_batches_sorted_eq;
    use datafusion::common::{DataFusionError, Result};
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path as ObjectPath;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use std::fs;
    use std::sync::Arc;
    use tempfile::TempDir;
    use url::Url;

    fn sample_batch(ids: Vec<i32>, names: Vec<&str>) -> RecordBatch {
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(ids)) as ArrayRef),
            ("name", Arc::new(StringArray::from(names)) as ArrayRef),
        ])
        .unwrap()
    }

    fn write_parquet_bytes(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        bytes
    }

    fn write_orc_bytes(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, batch.schema())
            .try_build()
            .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        bytes
    }

    #[tokio::test]
    async fn files_validates_arguments_and_maps_infer_errors() -> Result<()> {
        let dir = TempDir::new()?;
        let session = ExtendedSessionContext::default();
        let missing_sql = format!(
            "SELECT * FROM files('{}')",
            dir.path().join("missing.parquet").display()
        );

        for (sql, expected) in [
            ("SELECT * FROM files()", "files requires 1 argument"),
            (
                "SELECT * FROM files('a.parquet', 'b.parquet')",
                "files requires 1 argument",
            ),
            (
                "SELECT * FROM files(123)",
                "files: path must be a single-quoted string literal",
            ),
            (
                "SELECT * FROM files(NULL)",
                "files: path must be a single-quoted string literal",
            ),
            ("SELECT * FROM files('')", "files: path must not be empty"),
            (
                "SELECT * FROM files('   ')",
                "files: path must not be empty",
            ),
            (missing_sql.as_str(), "No files for table"),
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::Plan(_)),
                "expected Plan error for `{sql}`, got {err:?}"
            );
            assert!(
                err.to_string().contains(expected),
                "unexpected error for `{sql}`: {err}"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn files_refreshes_listings_per_bucket() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let runtime = session.session_context().runtime_env();
        let a = Arc::new(InMemory::new());
        let b = Arc::new(InMemory::new());
        a.put(&ObjectPath::from("events/a.json"), r#"{"id":1}"#.into())
            .await?;
        b.put(&ObjectPath::from("events/b.json"), r#"{"id":2}"#.into())
            .await?;
        runtime.register_object_store(&Url::parse("s3://bucket-a").unwrap(), a);
        runtime.register_object_store(&Url::parse("s3://bucket-b").unwrap(), b.clone());

        let sql = "SELECT id FROM files('s3://bucket-a/events/') UNION ALL \
                   SELECT id FROM files('s3://bucket-b/events/')";
        let batches = session.sql(sql).await?.collect().await?;
        assert_batches_sorted_eq!(
            ["+----+", "| id |", "+----+", "| 1  |", "| 2  |", "+----+"],
            &batches
        );

        b.put(&ObjectPath::from("events/c.json"), r#"{"id":3}"#.into())
            .await?;
        let batches = session.sql(sql).await?.collect().await?;
        assert_batches_sorted_eq!(
            [
                "+----+", "| id |", "+----+", "| 1  |", "| 2  |", "| 3  |", "+----+"
            ],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn files_resolves_orc_format_and_scheme_url_globs() -> Result<()> {
        let dir = TempDir::new()?;
        let session = ExtendedSessionContext::default();

        // Case-insensitive FILES(...) + registered OrcFormatFactory + file:// URL glob.
        fs::write(
            dir.path().join("events.orc"),
            write_orc_bytes(&sample_batch(vec![10, 20, 30], vec!["x", "y", "z"])),
        )?;
        let file_glob_url = format!("{}*.orc", Url::from_directory_path(dir.path()).unwrap());
        let local_batches = session
            .sql(&format!(
                "SELECT name FROM FILES('{file_glob_url}') WHERE id >= 20"
            ))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+------+", "| name |", "+------+", "| y    |", "| z    |", "+------+"
            ],
            &local_batches
        );

        // Remote scheme URL glob splitting + multiple files() invocations across CTE and JOIN.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(&ObjectPath::from("dir/_SUCCESS"), Vec::new().into())
            .await?;
        store
            .put(
                &ObjectPath::from("dir/a.orc"),
                write_orc_bytes(&sample_batch(vec![1, 2], vec!["alpha", "beta"])).into(),
            )
            .await?;
        store
            .put(
                &ObjectPath::from("dir/b.orc"),
                write_orc_bytes(&sample_batch(vec![3], vec!["gamma"])).into(),
            )
            .await?;
        store
            .put(
                &ObjectPath::from("lookup/scores.parquet"),
                write_parquet_bytes(&sample_batch(vec![2, 3], vec!["p2", "p3"])).into(),
            )
            .await?;
        session
            .session_context()
            .runtime_env()
            .register_object_store(&Url::parse("s3://bucket").unwrap(), store);

        let batches = session
            .sql(
                "WITH src AS (SELECT id, name FROM files('s3://bucket/dir/*.orc')) \
                 SELECT src.id, src.name, scores.name AS tag \
                 FROM src \
                 JOIN files('s3://bucket/lookup/scores.parquet') AS scores \
                   ON src.id = scores.id",
            )
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+-------+-----+",
                "| id | name  | tag |",
                "+----+-------+-----+",
                "| 2  | beta  | p2  |",
                "| 3  | gamma | p3  |",
                "+----+-------+-----+",
            ],
            &batches
        );

        Ok(())
    }
}
