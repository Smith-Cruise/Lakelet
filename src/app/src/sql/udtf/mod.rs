pub(crate) mod files;
mod full_text_search;
mod vector_search;

use crate::parser::ExtendedParser;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{
    DataFusionError, ResolvedTableReference, Result, ScalarValue, TableReference,
    internal_datafusion_err, plan_datafusion_err, plan_err,
};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, ObjectNamePart, Statement, TableFactor, Value,
    VisitMut, VisitorMut,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion_cli::functions::MetadataCacheFunc;
use files::{FILES_UDTF_NAME, FilesTableFunction};
use full_text_search::{FULL_TEXT_SEARCH_UDTF_NAME, FullTextSearchTableFunction};
use futures::FutureExt;
use std::ops::ControlFlow;
use std::sync::Arc;
use vector_search::{VECTOR_SEARCH_UDTF_NAME, VectorSearchTableFunction};

const TABLE_UDTFS: [(&str, usize); 2] = [
    (
        FULL_TEXT_SEARCH_UDTF_NAME,
        full_text_search::EXPECTED_ARG_COUNT,
    ),
    (VECTOR_SEARCH_UDTF_NAME, vector_search::EXPECTED_ARG_COUNT),
];

/// Register built-in table-valued functions on `session_context`.
pub(crate) fn register_udtfs(session_context: &SessionContext) {
    // `SELECT * FROM metadata_cache()` lists the parquet footers held in the
    // process-wide file metadata cache (path, size, hits), the same table
    // function datafusion-cli ships.
    session_context.register_udtf(
        "metadata_cache",
        Arc::new(MetadataCacheFunc::new(
            session_context.runtime_env().cache_manager.clone(),
        )),
    );
    session_context.register_udtf(
        FULL_TEXT_SEARCH_UDTF_NAME,
        Arc::new(FullTextSearchTableFunction),
    );
    session_context.register_udtf(VECTOR_SEARCH_UDTF_NAME, Arc::new(VectorSearchTableFunction));
    session_context.register_udtf(FILES_UDTF_NAME, Arc::new(FilesTableFunction::default()));
}

/// Targets discovered in UDTF calls that must be resolved asynchronously
/// before synchronous SQL planning runs.
pub(crate) struct PreprocessedUdtfs {
    pub(crate) table_references: Vec<TableReference>,
    pub(crate) file_paths: Vec<String>,
}

/// Normalize case-insensitive built-in UDTF invocations (`full_text_search`,
/// `vector_search`, `files`) in `statement` and collect their target table
/// references and file paths for async pre-resolution.
pub(crate) fn preprocess_statement(
    statement: &mut Statement,
    enable_ident_normalization: bool,
) -> Result<PreprocessedUdtfs> {
    let mut visitor = TableUdtfVisitor {
        enable_ident_normalization,
        table_references: Vec::new(),
        file_paths: Vec::new(),
    };
    if let ControlFlow::Break(err) = statement.visit(&mut visitor) {
        return Err(err);
    }
    Ok(PreprocessedUdtfs {
        table_references: visitor.table_references,
        file_paths: visitor.file_paths,
    })
}

struct TableUdtfVisitor {
    enable_ident_normalization: bool,
    table_references: Vec<TableReference>,
    file_paths: Vec<String>,
}

impl VisitorMut for TableUdtfVisitor {
    type Break = DataFusionError;

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        let TableFactor::Table {
            name,
            args: Some(table_func_args),
            ..
        } = table_factor
        else {
            return ControlFlow::Continue(());
        };

        if name.0.len() != 1 {
            return ControlFlow::Continue(());
        }
        let Some(ObjectNamePart::Identifier(ident)) = name.0.first_mut() else {
            return ControlFlow::Continue(());
        };

        let matches_udtf = |udtf_name: &str| {
            if ident.quote_style.is_none() {
                ident.value.eq_ignore_ascii_case(udtf_name)
            } else {
                ident.value == udtf_name
            }
        };

        if matches_udtf(FILES_UDTF_NAME) {
            if ident.quote_style.is_none() {
                ident.value = FILES_UDTF_NAME.to_string();
            }
            if table_func_args.args.len() != files::EXPECTED_ARG_COUNT {
                return ControlFlow::Continue(());
            }
            let Some(raw_path) = extract_sql_string_literal(&table_func_args.args[0]) else {
                return ControlFlow::Break(plan_datafusion_err!(
                    "{FILES_UDTF_NAME}: path must be a single-quoted string literal"
                ));
            };
            if raw_path.trim().is_empty() {
                return ControlFlow::Break(plan_datafusion_err!(
                    "{FILES_UDTF_NAME}: path must not be empty"
                ));
            }
            if !self.file_paths.iter().any(|existing| existing == raw_path) {
                self.file_paths.push(raw_path.to_string());
            }
            return ControlFlow::Continue(());
        }

        let matched = TABLE_UDTFS
            .into_iter()
            .find(|&(udtf_name, _)| matches_udtf(udtf_name));
        let Some((fn_name, expected_arg_count)) = matched else {
            return ControlFlow::Continue(());
        };

        // DataFusion looks up UDTF names case-sensitively in a HashMap.
        if ident.quote_style.is_none() {
            ident.value = fn_name.to_string();
        }

        // Let `TableFunctionImpl::call_with_args` report wrong argument counts.
        if table_func_args.args.len() != expected_arg_count {
            return ControlFlow::Continue(());
        }

        let Some(raw_table_name) = extract_sql_string_literal(&table_func_args.args[0]) else {
            return ControlFlow::Break(plan_datafusion_err!(
                "{fn_name}: table_name must be a single-quoted string literal"
            ));
        };

        match parse_table_reference(fn_name, raw_table_name, self.enable_ident_normalization) {
            Ok(table_ref) => {
                self.table_references.push(table_ref);
                ControlFlow::Continue(())
            }
            Err(err) => ControlFlow::Break(err),
        }
    }
}

pub(super) fn resolve_table_provider(
    fn_name: &str,
    session: &dyn Session,
    table_name: &str,
) -> Result<(ResolvedTableReference, Arc<dyn TableProvider>)> {
    let options = session.config_options();
    let table_ref = parse_table_reference(
        fn_name,
        table_name,
        options.sql_parser.enable_ident_normalization,
    )?;
    let resolved = table_ref.resolve(
        &options.catalog.default_catalog,
        &options.catalog.default_schema,
    );

    let Some(catalog) = session.catalog_list().catalog(resolved.catalog.as_ref()) else {
        return plan_err!("unknown catalog {}", resolved.catalog);
    };
    let Some(schema) = catalog.schema(resolved.schema.as_ref()) else {
        return plan_err!("Table {resolved} does not exist");
    };
    let provider = schema
        .table(resolved.table.as_ref())
        .now_or_never()
        .ok_or_else(|| {
            internal_datafusion_err!(
                "{fn_name}: table '{resolved}' was not pre-resolved in session catalog"
            )
        })??
        .ok_or_else(|| plan_datafusion_err!("Table {resolved} does not exist"))?;

    Ok((resolved, provider))
}

fn extract_sql_string_literal(arg: &FunctionArg) -> Option<&str> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Value(value))) = arg else {
        return None;
    };
    let Value::SingleQuotedString(s) = &value.value else {
        return None;
    };
    Some(s.as_str())
}

fn parse_table_reference(
    fn_name: &str,
    raw_table_name: &str,
    enable_ident_normalization: bool,
) -> Result<TableReference> {
    let trimmed = raw_table_name.trim();
    if trimmed.is_empty() {
        return plan_err!("{fn_name}: table_name must not be empty");
    }
    let object_name = ExtendedParser::parse_table_name(trimmed)?;
    object_name_to_table_reference(object_name, enable_ident_normalization)
}

pub(super) fn extract_string_literal(fn_name: &str, expr: &Expr, arg_name: &str) -> Result<String> {
    let Expr::Literal(scalar, _) = expr else {
        return plan_err!("{fn_name}: {arg_name} must be a string literal");
    };
    match scalar.try_as_str() {
        Some(Some(value)) => Ok(value.to_string()),
        Some(None) => plan_err!("{fn_name}: {arg_name} must not be NULL"),
        None => plan_err!("{fn_name}: {arg_name} must be a string literal"),
    }
}

pub(super) fn extract_limit_literal(fn_name: &str, expr: &Expr) -> Result<i64> {
    match expr {
        Expr::Literal(scalar, _) => scalar_to_i64(fn_name, scalar),
        Expr::Negative(inner) => {
            let value = extract_limit_literal(fn_name, inner)?;
            value
                .checked_neg()
                .ok_or_else(|| plan_datafusion_err!("{fn_name}: limit is out of range"))
        }
        _ => plan_err!("{fn_name}: limit must be an integer literal"),
    }
}

fn scalar_to_i64(fn_name: &str, scalar: &ScalarValue) -> Result<i64> {
    match scalar {
        ScalarValue::Int8(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int32(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int64(Some(v)) => Ok(*v),
        ScalarValue::UInt8(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt16(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt32(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt64(Some(v)) => {
            i64::try_from(*v).map_err(|_| plan_datafusion_err!("{fn_name}: limit is out of range"))
        }
        ScalarValue::Null
        | ScalarValue::Int8(None)
        | ScalarValue::Int16(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int64(None)
        | ScalarValue::UInt8(None)
        | ScalarValue::UInt16(None)
        | ScalarValue::UInt32(None)
        | ScalarValue::UInt64(None) => plan_err!("{fn_name}: limit must not be NULL"),
        _ => plan_err!("{fn_name}: limit must be an integer literal"),
    }
}
