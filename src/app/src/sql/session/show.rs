use super::ExtendedSessionContext;
use crate::catalog::{CatalogConfig, INFORMATION_SCHEMA_SHOW_VARIABLES, INTERNAL_CATALOG};
use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::information_schema::INFORMATION_SCHEMA;
use datafusion::common::{Result, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::sqlparser::ast::{
    ObjectName, ObjectNamePart, ShowCreateObject, ShowStatementFilter, ShowStatementFilterPosition,
    ShowStatementInParentType, ShowStatementOptions,
};
use datafusion::prelude::{col, lit};
use std::sync::Arc;

impl ExtendedSessionContext {
    pub(super) async fn handle_show_variables(
        &self,
        filter: &Option<ShowStatementFilter>,
    ) -> Result<DataFrame> {
        let predicate = match filter {
            None => None,
            Some(ShowStatementFilter::Like(pattern)) => {
                Some(col("name").like(lit(pattern.clone())))
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "SHOW VARIABLES only supports LIKE filters".to_string(),
                ));
            }
        };
        let table = TableReference::full(
            INTERNAL_CATALOG,
            INFORMATION_SCHEMA,
            INFORMATION_SCHEMA_SHOW_VARIABLES,
        );
        self.resolve_tables(std::slice::from_ref(&table)).await?;

        let mut dataframe = self.session_context.table(table).await?.select_columns(&[
            "name",
            "value",
            "description",
        ])?;
        if let Some(predicate) = predicate {
            dataframe = dataframe.filter(predicate)?;
        }
        dataframe.sort(vec![col("name").sort(true, false)])
    }

    fn show_like_filter(show_options: &ShowStatementOptions) -> Option<ShowStatementFilter> {
        match &show_options.filter_position {
            None => None,
            Some(ShowStatementFilterPosition::Infix(filter))
            | Some(ShowStatementFilterPosition::Suffix(filter)) => match filter {
                ShowStatementFilter::Like(pattern) => {
                    Some(ShowStatementFilter::Like(pattern.clone()))
                }
                _ => None,
            },
        }
    }

    pub(super) fn handle_show_catalogs(
        &self,
        show_options: &ShowStatementOptions,
    ) -> Result<DataFrame> {
        let catalogs = self.lakelet_context.catalog_manager.list_catalogs();
        let mut catalog_names = Vec::with_capacity(catalogs.len());
        let mut catalog_types = Vec::with_capacity(catalogs.len());

        // The config itself is deliberately not exposed: it holds storage
        // credentials.
        for (catalog_name, catalog_config) in catalogs {
            catalog_names.push(catalog_name);
            match catalog_config {
                CatalogConfig::Tpch(_) => catalog_types.push("TPCH".to_string()),
                CatalogConfig::Tpcds(_) => catalog_types.push("TPCDS".to_string()),
                CatalogConfig::IcebergHadoop(_) => catalog_types.push("ICEBERG-HADOOP".to_string()),
                CatalogConfig::IcebergRest(_) => catalog_types.push("ICEBERG-REST".to_string()),
                CatalogConfig::Internal => catalog_types.push("INTERNAL".to_string()),
                CatalogConfig::HMS(_) => catalog_types.push("HMS".to_string()),
                CatalogConfig::GLUE(_) => catalog_types.push("GLUE".to_string()),
                CatalogConfig::PaimonFS(_) => catalog_types.push("PAIMON-FS".to_string()),
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, false),
            Field::new("catalog_type", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(catalog_names)),
                Arc::new(StringArray::from(catalog_types)),
            ],
        )
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let mut dataframe = self.session_context.read_batch(batch)?;
        if let Some(ShowStatementFilter::Like(pattern)) = Self::show_like_filter(show_options) {
            dataframe = dataframe.filter(col("catalog_name").like(lit(pattern)))?;
        }
        dataframe.sort(vec![col("catalog_name").sort(true, false)])
    }

    pub(super) async fn handle_show_schemas(
        &self,
        show_options: &ShowStatementOptions,
    ) -> Result<DataFrame> {
        let default_catalog = self
            .session_context
            .state()
            .config()
            .options()
            .catalog
            .default_catalog
            .clone();
        let catalog_name = Self::resolve_show_scope(show_options, "SHOW SCHEMAS", 1)?
            .map_or_else(|| default_catalog, |parts| parts[0].clone());

        let Some(catalog) = self.catalog_provider_list.get_catalog(&catalog_name) else {
            return Err(DataFusionError::Plan(format!(
                "unknown catalog {}",
                catalog_name
            )));
        };
        let schema_names = catalog.list_schema_names().await?;
        self.build_show_names_dataframe(
            "schema_name",
            schema_names,
            Self::show_like_filter(show_options),
        )
    }

    pub(super) async fn handle_show_tables(
        &self,
        show_options: &ShowStatementOptions,
    ) -> Result<DataFrame> {
        let state = self.session_context.state();
        let catalog_options = &state.config().options().catalog;
        let default_catalog = catalog_options.default_catalog.clone();
        let default_schema = catalog_options.default_schema.clone();
        let (catalog_name, schema_name) =
            match Self::resolve_show_scope(show_options, "SHOW TABLES", 2)? {
                None => (default_catalog, default_schema),
                Some(parts) if parts.len() == 1 => (default_catalog, parts[0].clone()),
                Some(parts) => (parts[0].clone(), parts[1].clone()),
            };

        let Some(catalog) = self.catalog_provider_list.get_catalog(&catalog_name) else {
            return Err(DataFusionError::Plan(format!(
                "unknown catalog {}",
                catalog_name
            )));
        };
        let tables = catalog.list_tables(&schema_name).await?;
        let mut table_names = Vec::with_capacity(tables.len());
        let mut table_types = Vec::with_capacity(tables.len());
        for table in tables {
            table_names.push(table.table_name);
            table_types.push(table.table_type.as_str());
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("table_name", DataType::Utf8, false),
            Field::new("table_type", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(table_names)),
                Arc::new(StringArray::from(table_types)),
            ],
        )
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let mut dataframe = self.session_context.read_batch(batch)?;
        if let Some(ShowStatementFilter::Like(pattern)) = Self::show_like_filter(show_options) {
            dataframe = dataframe.filter(col("table_name").like(lit(pattern)))?;
        }
        dataframe.sort(vec![col("table_name").sort(true, false)])
    }

    fn resolve_show_scope(
        show_options: &ShowStatementOptions,
        statement_name: &str,
        max_parts: usize,
    ) -> Result<Option<Vec<String>>> {
        let Some(show_in) = &show_options.show_in else {
            return Ok(None);
        };
        if show_in.parent_type.as_ref().is_some_and(|parent_type| {
            !matches!(
                parent_type,
                ShowStatementInParentType::Database | ShowStatementInParentType::Schema
            )
        }) {
            return Err(DataFusionError::Plan(format!(
                "{statement_name} does not support {} scope",
                show_in.parent_type.as_ref().unwrap()
            )));
        }
        let parent_name = show_in.parent_name.as_ref().ok_or_else(|| {
            DataFusionError::Plan(format!("{statement_name} requires a scope name"))
        })?;
        let parts = parent_name
            .0
            .iter()
            .map(Self::convert_object_name_part_to_string)
            .collect::<Result<Vec<_>>>()?;
        if parts.is_empty() || parts.len() > max_parts {
            return Err(DataFusionError::Plan(format!(
                "{statement_name} supports at most {max_parts} scope name part(s)"
            )));
        }
        Ok(Some(parts))
    }

    fn convert_object_name_part_to_string(part: &ObjectNamePart) -> Result<String> {
        part.as_ident()
            .map(|ident| ident.value.clone())
            .ok_or_else(|| {
                DataFusionError::Plan(format!("unsupported SHOW scope name part: {part}"))
            })
    }

    fn build_show_names_dataframe(
        &self,
        column_name: &str,
        names: Vec<String>,
        filter: Option<ShowStatementFilter>,
    ) -> Result<DataFrame> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            column_name,
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(names))])
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let mut dataframe = self.session_context.read_batch(batch)?;
        if let Some(ShowStatementFilter::Like(pattern)) = filter {
            dataframe = dataframe.filter(col(column_name).like(lit(pattern)))?;
        }
        dataframe.sort(vec![col(column_name).sort(true, false)])
    }

    pub(super) async fn handle_show_create_stmt(
        &self,
        obj_type: &ShowCreateObject,
        obj_name: &ObjectName,
    ) -> Result<DataFrame> {
        if obj_type != &ShowCreateObject::Table {
            return Err(DataFusionError::NotImplemented(format!(
                "SHOW CREATE {obj_type} is not implemented"
            )));
        }

        let name = self.resolve_ddl_table_name(obj_name)?;
        if name.table.contains('$') {
            return Err(DataFusionError::NotImplemented(
                "SHOW CREATE TABLE is not implemented for metadata tables".to_string(),
            ));
        }

        // Resolve only the target table, not DataFusion's synthetic
        // information_schema references for SHOW CREATE.
        self.resolve_tables(&[TableReference::from(name.clone())])
            .await?;
        let (catalog_name, schema_name, table_name) = (&name.catalog, &name.schema, &name.table);
        let catalog_provider = self
            .session_context
            .catalog(catalog_name)
            .ok_or_else(|| DataFusionError::Plan(format!("unknown catalog {}", catalog_name)))?;
        let schema_provider = catalog_provider
            .schema(schema_name)
            .ok_or_else(|| DataFusionError::Plan(format!("unknown schema {}", schema_name)))?;
        let table_provider = schema_provider.table(table_name).await?.ok_or_else(|| {
            DataFusionError::Plan(format!(
                "table '{}.{}.{}' not found",
                catalog_name, schema_name, table_name
            ))
        })?;
        let definition = table_provider.get_table_definition().ok_or_else(|| {
            DataFusionError::NotImplemented(format!(
                "SHOW CREATE TABLE is not implemented for table {catalog_name}.{schema_name}.{table_name}"
            ))
        })?;

        self.build_show_create_table_dataframe(definition.to_string())
    }

    fn build_show_create_table_dataframe(&self, definition: String) -> Result<DataFrame> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "definition",
            DataType::Utf8,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![definition]))])
                .map_err(|error| DataFusionError::External(Box::new(error)))?;

        self.session_context.read_batch(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::ExtendedParser;
    use crate::statements::ExtendedStatement;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::assert_contains;
    use datafusion::logical_expr::sqlparser::ast::Statement;

    #[tokio::test]
    async fn test_show_variables_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session.sql("show variables").await?.collect().await?;
        let schema = batches[0].schema();
        let output = pretty_format_batches(&batches)?.to_string();

        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "name");
        assert_eq!(schema.field(1).name(), "value");
        assert_eq!(schema.field(2).name(), "description");
        assert_contains!(output.as_str(), "datafusion.execution.target_partitions");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_variables_like_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show variables like '%target_partitions%'")
            .await?
            .collect()
            .await?;
        let schema = batches[0].schema();
        let output = pretty_format_batches(&batches)?.to_string();

        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "name");
        assert_eq!(schema.field(1).name(), "value");
        assert_eq!(schema.field(2).name(), "description");
        assert_contains!(output.as_str(), "datafusion.execution.target_partitions");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_catalogs_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session.sql("show catalogs").await?.collect().await?;
        let schema = batches[0].schema();
        let output = pretty_format_batches(&batches)?.to_string();

        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "catalog_name");
        assert_eq!(schema.field(1).name(), "catalog_type");
        assert_contains!(output.as_str(), "internal");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_catalogs_like_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show catalogs like '%tern%'")
            .await?
            .collect()
            .await?;
        let output = pretty_format_batches(&batches)?.to_string();

        assert_contains!(output.as_str(), "internal");
        let batches = session
            .sql("show catalogs like 'missing_catalog%'")
            .await?
            .collect()
            .await?;
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            0
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_show_schemas_like_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show schemas like '%formation%'")
            .await?
            .collect()
            .await?;
        let output = pretty_format_batches(&batches)?.to_string();

        assert_contains!(output.as_str(), "information_schema");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_schemas_from_catalog_like_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show schemas from internal like 'information_schem_'")
            .await?
            .collect()
            .await?;
        let output = pretty_format_batches(&batches)?.to_string();

        assert_contains!(output.as_str(), "information_schema");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_tables_like_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show tables like '%variable%'")
            .await?
            .collect()
            .await?;
        let output = pretty_format_batches(&batches)?.to_string();
        assert_contains!(output.as_str(), "variables");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_tables_from_schema_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show tables from information_schema")
            .await?
            .collect()
            .await?;
        let output = pretty_format_batches(&batches)?.to_string();

        assert_contains!(output.as_str(), "variables");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_tables_from_catalog_schema_like_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show tables from internal.information_schema like '%variable%'")
            .await?
            .collect()
            .await?;
        let output = pretty_format_batches(&batches)?.to_string();

        assert_contains!(output.as_str(), "variables");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_tables_from_internal_information_schema_no_catalog_virtual_tables()
    -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("show tables from internal.information_schema")
            .await?
            .collect()
            .await?;
        assert_eq!(batches[0].schema().field(0).name(), "table_name");
        assert_eq!(batches[0].schema().field(1).name(), "table_type");
        let output = pretty_format_batches(&batches)?.to_string();

        assert_contains!(output.as_str(), "variables");
        assert_contains!(output.as_str(), "BASE TABLE");
        assert!(!output.contains("catalogs"));
        assert!(!output.contains("schemas"));
        assert!(!output.contains("tables"));
        Ok(())
    }

    #[tokio::test]
    async fn test_internal_information_schema_variables_execution() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let batches = session
            .sql("select name, value from internal.information_schema.variables limit 1")
            .await?
            .collect()
            .await?;

        assert_eq!(batches[0].schema().field(0).name(), "name");
        assert_eq!(batches[0].schema().field(1).name(), "value");
        Ok(())
    }

    #[tokio::test]
    async fn test_show_scope_errors() {
        let session = ExtendedSessionContext::default();

        let error = session
            .sql("show schemas from missing_catalog")
            .await
            .unwrap_err();
        assert_contains!(error.to_string(), "unknown catalog missing_catalog");

        let error = session
            .sql("show tables from missing_schema")
            .await
            .unwrap_err();
        assert_contains!(error.to_string(), "schema missing_schema not exist");

        let error = session
            .sql("show tables from internal.information_schema.extra")
            .await
            .unwrap_err();
        assert_contains!(error.to_string(), "supports at most 2 scope name part(s)");
    }

    #[test]
    fn test_resolve_show_create_table_name() -> Result<()> {
        let session = ExtendedSessionContext::default();

        let stmt = ExtendedParser::parse_sql("show create table tbl")?;
        let ExtendedStatement::SQLStatement(stmt) = &stmt[0];
        if let Statement::ShowCreate { obj_name, .. } = stmt.as_ref() {
            assert_eq!(
                TableReference::from(session.resolve_ddl_table_name(obj_name)?),
                TableReference::full(INTERNAL_CATALOG, INFORMATION_SCHEMA, "tbl")
            );
        } else {
            panic!("expected SHOW CREATE TABLE statement");
        }

        let stmt = ExtendedParser::parse_sql("show create table db.tbl")?;
        let ExtendedStatement::SQLStatement(stmt) = &stmt[0];
        if let Statement::ShowCreate { obj_name, .. } = stmt.as_ref() {
            assert_eq!(
                TableReference::from(session.resolve_ddl_table_name(obj_name)?),
                TableReference::full(INTERNAL_CATALOG, "db", "tbl")
            );
        } else {
            panic!("expected SHOW CREATE TABLE statement");
        }

        let stmt = ExtendedParser::parse_sql("show create table catalog.db.tbl")?;
        let ExtendedStatement::SQLStatement(stmt) = &stmt[0];
        if let Statement::ShowCreate { obj_name, .. } = stmt.as_ref() {
            assert_eq!(
                TableReference::from(session.resolve_ddl_table_name(obj_name)?),
                TableReference::full("catalog", "db", "tbl")
            );
        } else {
            panic!("expected SHOW CREATE TABLE statement");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_show_create_loads_target_table() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let stmt = ExtendedParser::parse_sql("show create table variables")?;
        let ExtendedStatement::SQLStatement(stmt) = &stmt[0];
        if let Statement::ShowCreate { obj_name, obj_type } = stmt.as_ref() {
            // The table must be loaded before its missing definition is reported.
            let err = session
                .handle_show_create_stmt(obj_type, obj_name)
                .await
                .unwrap_err();
            assert!(matches!(err, DataFusionError::NotImplemented(_)));
            assert_contains!(
                err.to_string(),
                "SHOW CREATE TABLE is not implemented for table internal.information_schema.variables"
            );
        } else {
            panic!("expected SHOW CREATE TABLE statement");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_show_create_rejects_metadata_table() -> Result<()> {
        let session = ExtendedSessionContext::default();
        let stmt = ExtendedParser::parse_sql("show create table \"tbl$data_files\"")?;
        let ExtendedStatement::SQLStatement(stmt) = &stmt[0];
        if let Statement::ShowCreate { obj_name, obj_type } = stmt.as_ref() {
            let err = session
                .handle_show_create_stmt(obj_type, obj_name)
                .await
                .unwrap_err();
            assert_contains!(err.to_string(), "metadata tables");
        } else {
            panic!("expected SHOW CREATE TABLE statement");
        }

        Ok(())
    }
}
