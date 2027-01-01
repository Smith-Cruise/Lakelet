use super::extract_string_literal;
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{
    DataFusionError, Result, internal_datafusion_err, plan_datafusion_err, plan_err,
};
use datafusion::datasource::listing::{
    ListingTable, ListingTableConfig, ListingTableConfigExt, ListingTableUrl,
};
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
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::fs;
    use std::io::Write;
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
    async fn files_validates_arguments() {
        let session = ExtendedSessionContext::default();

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
    }

    #[tokio::test]
    async fn files_queries_local_parquet_orc_csv_and_json() -> Result<()> {
        let dir = TempDir::new()?;
        let session = ExtendedSessionContext::default();

        // Parquet
        let parquet_path = dir.path().join("users.parquet");
        fs::write(
            &parquet_path,
            write_parquet_bytes(&sample_batch(vec![1, 2], vec!["alice", "bob"])),
        )?;
        let parquet_batches = session
            .sql(&format!(
                "SELECT id, name FROM FILES('{}') WHERE id = 2",
                parquet_path.display()
            ))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+------+",
                "| id | name |",
                "+----+------+",
                "| 2  | bob  |",
                "+----+------+",
            ],
            &parquet_batches
        );

        // ORC with filter and projection
        let orc_path = dir.path().join("events.orc");
        fs::write(
            &orc_path,
            write_orc_bytes(&sample_batch(vec![10, 20, 30], vec!["x", "y", "z"])),
        )?;
        let orc_batches = session
            .sql(&format!(
                "SELECT name FROM files('{}') WHERE id >= 20",
                orc_path.display()
            ))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+------+", "| name |", "+------+", "| y    |", "| z    |", "+------+"
            ],
            &orc_batches
        );

        // Plain CSV and gzipped CSV
        let csv_path = dir.path().join("items.csv");
        fs::write(&csv_path, "id,name\n1,pen\n2,book\n")?;
        let csv_batches = session
            .sql(&format!("SELECT * FROM files('{}')", csv_path.display()))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+------+",
                "| id | name |",
                "+----+------+",
                "| 1  | pen  |",
                "| 2  | book |",
                "+----+------+",
            ],
            &csv_batches
        );

        let csv_gz_path = dir.path().join("items.csv.gz");
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(b"id,name\n3,lamp\n")?;
        fs::write(&csv_gz_path, encoder.finish()?)?;
        let csv_gz_batches = session
            .sql(&format!("SELECT * FROM files('{}')", csv_gz_path.display()))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+------+",
                "| id | name |",
                "+----+------+",
                "| 3  | lamp |",
                "+----+------+",
            ],
            &csv_gz_batches
        );

        // JSON
        let json_path = dir.path().join("records.json");
        fs::write(&json_path, "{\"id\":7,\"name\":\"sun\"}\n")?;
        let json_batches = session
            .sql(&format!(
                "SELECT id, name FROM files('{}')",
                json_path.display()
            ))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+------+",
                "| id | name |",
                "+----+------+",
                "| 7  | sun  |",
                "+----+------+",
            ],
            &json_batches
        );

        Ok(())
    }

    #[tokio::test]
    async fn files_handles_directories_globs_and_partitions() -> Result<()> {
        let dir = TempDir::new()?;
        let session = ExtendedSessionContext::default();

        // Partitioned ORC directory.
        let part_a = dir.path().join("orc_table").join("dt=2027-01-01");
        let part_b = dir.path().join("orc_table").join("dt=2027-01-02");
        fs::create_dir_all(&part_a)?;
        fs::create_dir_all(&part_b)?;
        fs::write(
            part_a.join("part-0.orc"),
            write_orc_bytes(&sample_batch(vec![1], vec!["jan1"])),
        )?;
        fs::write(
            part_b.join("part-0.orc"),
            write_orc_bytes(&sample_batch(vec![2], vec!["jan2"])),
        )?;

        let dir_batches = session
            .sql(&format!(
                "SELECT id, name, dt FROM files('{}/') WHERE dt = '2027-01-02'",
                dir.path().join("orc_table").display()
            ))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+------+------------+",
                "| id | name | dt         |",
                "+----+------+------------+",
                "| 2  | jan2 | 2027-01-02 |",
                "+----+------+------------+",
            ],
            &dir_batches
        );

        // Local glob matching only parquet files in a mixed directory.
        let mixed_dir = dir.path().join("mixed");
        fs::create_dir_all(&mixed_dir)?;
        fs::write(
            mixed_dir.join("p1.parquet"),
            write_parquet_bytes(&sample_batch(vec![1], vec!["one"])),
        )?;
        fs::write(
            mixed_dir.join("p2.parquet"),
            write_parquet_bytes(&sample_batch(vec![2], vec!["two"])),
        )?;
        fs::write(mixed_dir.join("notes.txt"), b"not parquet")?;

        let glob_batches = session
            .sql(&format!(
                "SELECT id, name FROM files('{}/*.parquet')",
                mixed_dir.display()
            ))
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+------+",
                "| id | name |",
                "+----+------+",
                "| 1  | one  |",
                "| 2  | two  |",
                "+----+------+",
            ],
            &glob_batches
        );

        Ok(())
    }

    #[tokio::test]
    async fn files_supports_remote_url_globs_joins_and_ctes() -> Result<()> {
        let session = ExtendedSessionContext::default();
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

    #[tokio::test]
    async fn files_reports_plan_errors_for_missing_or_unsupported_files() -> Result<()> {
        let dir = TempDir::new()?;
        let session = ExtendedSessionContext::default();

        let missing = session
            .sql(&format!(
                "SELECT * FROM files('{}')",
                dir.path().join("missing.parquet").display()
            ))
            .await
            .unwrap_err();
        assert!(matches!(missing, DataFusionError::Plan(_)));
        assert!(missing.to_string().contains("No files for table"));

        let no_ext = dir.path().join("000000_0");
        fs::write(&no_ext, b"data")?;
        let no_ext_err = session
            .sql(&format!("SELECT * FROM files('{}')", no_ext.display()))
            .await
            .unwrap_err();
        assert!(matches!(no_ext_err, DataFusionError::Plan(_)));
        assert!(
            no_ext_err
                .to_string()
                .contains("No file_format found with extension")
        );

        let unknown_ext = dir.path().join("data.xml");
        fs::write(&unknown_ext, b"<root/>")?;
        let unknown_err = session
            .sql(&format!("SELECT * FROM files('{}')", unknown_ext.display()))
            .await
            .unwrap_err();
        assert!(matches!(unknown_err, DataFusionError::Plan(_)));
        assert!(
            unknown_err
                .to_string()
                .contains("No file_format found with extension")
        );

        Ok(())
    }
}
