mod ddl;
mod describe;
mod procedure;
mod show;
mod r#use;

use crate::catalog::{INTERNAL_CATALOG, LakeletCatalogProviderList};
use crate::context::LakeletContext;
use crate::parser::ExtendedParser;
use crate::statements::ExtendedStatement;
use datafusion::catalog::AsyncCatalogProviderList;
use datafusion::catalog::information_schema::INFORMATION_SCHEMA;
use datafusion::common::{Result, TableReference};
use datafusion::config::ConfigOptions;
use datafusion::dataframe::DataFrame;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::sqlparser::ast::{ObjectType, Statement};
use datafusion::logical_expr::{ExplainFormat, LogicalPlan};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as DataFusionStatement;
use datafusion_cli::functions::MetadataCacheFunc;
use std::sync::Arc;

pub struct ExtendedSessionContext {
    // Injected by the server entry point and shared across sessions, so
    // catalog providers and their metastore clients are built once per
    // process instead of per statement.
    catalog_provider_list: Arc<LakeletCatalogProviderList>,
    lakelet_context: Arc<LakeletContext>,
    session_context: SessionContext,
}

// Only for unit tests
impl Default for ExtendedSessionContext {
    fn default() -> Self {
        let lakelet_context = Arc::new(LakeletContext::default());
        let runtime_env = Arc::new(RuntimeEnv::default());
        let catalog_provider_list = Arc::new(
            LakeletCatalogProviderList::new(lakelet_context.clone())
                .expect("the internal catalog is always constructible"),
        );
        Self::new(catalog_provider_list, lakelet_context, runtime_env)
    }
}

impl ExtendedSessionContext {
    pub fn new(
        catalog_provider_list: Arc<LakeletCatalogProviderList>,
        lakelet_context: Arc<LakeletContext>,
        runtime_env: Arc<RuntimeEnv>,
    ) -> Self {
        let catalog = lakelet_context
            .default_catalog
            .as_deref()
            .unwrap_or(INTERNAL_CATALOG);
        let schema = lakelet_context
            .default_schema
            .as_deref()
            .unwrap_or(INFORMATION_SCHEMA);
        let mut options = ConfigOptions::new();
        options.explain.format = ExplainFormat::Tree;
        let session_config =
            SessionConfig::from(options).with_default_catalog_and_schema(catalog, schema);
        let session_context = SessionContext::new_with_config_rt(session_config, runtime_env);
        // `SELECT * FROM metadata_cache()` lists the parquet footers held in the
        // process-wide file metadata cache (path, size, hits), the same table
        // function datafusion-cli ships.
        session_context.register_udtf(
            "metadata_cache",
            Arc::new(MetadataCacheFunc::new(
                session_context.runtime_env().cache_manager.clone(),
            )),
        );
        Self {
            catalog_provider_list,
            session_context,
            lakelet_context,
        }
    }

    pub async fn sql(&self, sql: &str) -> Result<DataFrame> {
        let statement = Self::parse_single_statement(sql)?;
        self.create_dataframe(&statement).await
    }

    fn parse_single_statement(sql: &str) -> Result<ExtendedStatement> {
        let mut parser = ExtendedParser::parse_sql(sql)?;
        if parser.len() != 1 {
            // A client error, not an execution failure: callers map `Plan` to
            // 400 / INVALID_ARGUMENT rather than a generic internal error.
            return Err(DataFusionError::Plan(format!(
                "Expected exactly one SQL statement, got {}: {}",
                parser.len(),
                sql
            )));
        }

        Ok(parser
            .pop_front()
            .expect("exactly one statement was parsed"))
    }

    pub async fn create_dataframe(&self, statement: &ExtendedStatement) -> Result<DataFrame> {
        let statement = match statement {
            ExtendedStatement::SQLStatement(stmt) => match stmt.as_ref() {
                Statement::Call(function) => {
                    return self.handle_call_stmt(function).await;
                }
                Statement::CreateTable(create) => {
                    return self.handle_create_table_stmt(create).await;
                }
                Statement::CreateSchema {
                    schema_name,
                    if_not_exists,
                    with,
                    ..
                } => {
                    return self
                        .handle_create_schema_stmt(schema_name, with.as_deref(), *if_not_exists)
                        .await;
                }
                Statement::Drop {
                    object_type:
                        object_type @ (ObjectType::Table | ObjectType::View | ObjectType::Schema),
                    names,
                    if_exists,
                    cascade,
                    ..
                } => {
                    return self
                        .handle_drop_stmt(object_type, names, *if_exists, *cascade)
                        .await;
                }
                Statement::ShowVariables { filter, .. } => {
                    return self.handle_show_variables(filter).await;
                }
                Statement::Use(use_stmt) => {
                    return self.handle_use_stmt(use_stmt).await;
                }
                Statement::ShowCatalogs { show_options, .. } => {
                    return self.handle_show_catalogs(show_options);
                }
                Statement::ShowSchemas { show_options, .. } => {
                    return self.handle_show_schemas(show_options).await;
                }
                Statement::ShowTables { show_options, .. } => {
                    return self.handle_show_tables(show_options).await;
                }
                Statement::ShowCreate { obj_type, obj_name } => {
                    return self.handle_show_create_stmt(obj_type, obj_name).await;
                }
                _ => stmt.clone(),
            },
        };

        let plan = self.plan_statement(statement).await?;
        if let LogicalPlan::DescribeTable(describe) = &plan {
            return self.describe_dataframe(describe);
        }
        self.session_context.execute_logical_plan(plan).await
    }

    /// Resolve table references and use the same SQL planner for user and internal statements.
    async fn plan_statement(&self, statement: Box<Statement>) -> Result<LogicalPlan> {
        let statement = DataFusionStatement::Statement(statement);
        let references = self
            .session_context
            .state()
            .resolve_table_references(&statement)?;
        self.resolve_tables(&references).await?;

        // Use fresh state so planning sees the catalogs registered above.
        self.session_context
            .state()
            .statement_to_plan(statement)
            .await
    }

    async fn resolve_tables(&self, references: &[TableReference]) -> Result<()> {
        // Now we can asynchronously resolve the table references to get a cached catalog
        // that we can use for our query. The provider list is shared across
        // statements, so catalog providers and their metastore clients are
        // reused instead of rebuilt per statement.
        let resolved_catalog_providers = self
            .catalog_provider_list
            .resolve(references, self.session_context.state().config())
            .await?;
        self.session_context
            .register_catalog_list(resolved_catalog_providers);
        Ok(())
    }

    pub fn task_ctx(&self) -> Arc<TaskContext> {
        self.session_context.task_ctx()
    }

    pub fn session_context(&self) -> &SessionContext {
        &self.session_context
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::BooleanArray;

    #[tokio::test]
    async fn distinct_predicates_bind_before_boolean_operators() -> Result<()> {
        let ctx = ExtendedSessionContext::default();
        let batches = ctx
            .sql(
                "SELECT 1 IS DISTINCT FROM 2 OR 3 IS DISTINCT FROM 4,
                        NULL IS NOT DISTINCT FROM NULL AND 2 IS NOT DISTINCT FROM 3,
                        TRUE IS NOT DISTINCT FROM (FALSE OR TRUE),
                        FALSE IS DISTINCT FROM TRUE AND NULL IS DISTINCT FROM NULL OR TRUE",
            )
            .await?
            .collect()
            .await?;
        for (column, expected) in batches[0].columns().iter().zip([true, false, true, true]) {
            assert_eq!(
                column.as_any().downcast_ref::<BooleanArray>().unwrap(),
                &BooleanArray::from(vec![expected])
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn metadata_cache_table_function_is_registered() -> Result<()> {
        let ctx = ExtendedSessionContext::default();
        let df = ctx.sql("SELECT path, hits FROM metadata_cache()").await?;
        let batches = df.collect().await?;
        // Nothing has been scanned yet, so the cache is empty; the query itself
        // must plan and run.
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
        Ok(())
    }
}
