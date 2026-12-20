use crate::catalog::FullTextSearchRequest;
use crate::parser::ExtendedParser;
use crate::table_format::paimon::{LakeletPaimonTableProvider, PaimonFullTextSearchTableProvider};
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{
    DataFusionError, Result, ScalarValue, TableReference, internal_datafusion_err, not_impl_err,
    plan_datafusion_err, plan_err,
};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, ObjectNamePart, Statement, TableFactor, Value,
    VisitMut, VisitorMut,
};
use datafusion::sql::planner::object_name_to_table_reference;
use futures::FutureExt;
use std::ops::ControlFlow;
use std::sync::Arc;

pub(super) const FULL_TEXT_SEARCH_UDTF_NAME: &str = "full_text_search";
const EXPECTED_ARG_COUNT: usize = 4;

/// Stateless table-valued function implementing
/// `full_text_search(table_name, column_name, query, limit)`.
///
/// `ExtendedSessionContext::plan_statement` pre-resolves every `full_text_search`
/// table reference into the session's in-memory `ResolvedCatalogProviderList`
/// before planning, so `call_with_args` reads the cached `TableProvider` directly
/// from `args.session().catalog_list()`.
#[derive(Debug, Default)]
pub(super) struct FullTextSearchTableFunction;

/// Normalize case-insensitive `full_text_search(...)` invocations in `statement`
/// and collect their target table references for async catalog/table resolution.
pub(super) fn preprocess_statement(
    statement: &mut Statement,
    enable_ident_normalization: bool,
) -> Result<Vec<TableReference>> {
    let mut visitor = FullTextSearchVisitor {
        enable_ident_normalization,
        table_references: Vec::new(),
    };
    if let ControlFlow::Break(err) = statement.visit(&mut visitor) {
        return Err(err);
    }
    Ok(visitor.table_references)
}

struct FullTextSearchVisitor {
    enable_ident_normalization: bool,
    table_references: Vec<TableReference>,
}

impl VisitorMut for FullTextSearchVisitor {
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

        let is_full_text_search = if ident.quote_style.is_none() {
            ident.value.eq_ignore_ascii_case(FULL_TEXT_SEARCH_UDTF_NAME)
        } else {
            ident.value == FULL_TEXT_SEARCH_UDTF_NAME
        };
        if !is_full_text_search {
            return ControlFlow::Continue(());
        }

        // DataFusion looks up UDTF names case-sensitively in a HashMap.
        if ident.quote_style.is_none() {
            ident.value = FULL_TEXT_SEARCH_UDTF_NAME.to_string();
        }

        // Let `TableFunctionImpl::call_with_args` report wrong argument counts.
        if table_func_args.args.len() != EXPECTED_ARG_COUNT {
            return ControlFlow::Continue(());
        }

        let Some(raw_table_name) = extract_sql_string_literal(&table_func_args.args[0]) else {
            return ControlFlow::Break(plan_datafusion_err!(
                "full_text_search: table_name must be a single-quoted string literal"
            ));
        };

        match parse_table_reference(raw_table_name, self.enable_ident_normalization) {
            Ok(table_ref) => {
                self.table_references.push(table_ref);
                ControlFlow::Continue(())
            }
            Err(err) => ControlFlow::Break(err),
        }
    }
}

impl TableFunctionImpl for FullTextSearchTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if exprs.len() != EXPECTED_ARG_COUNT {
            return plan_err!(
                "full_text_search requires {EXPECTED_ARG_COUNT} arguments: (table_name, column_name, query, limit), got {}",
                exprs.len()
            );
        }

        let table_name = extract_string_literal(&exprs[0], "table_name")?;
        let column_name = extract_string_literal(&exprs[1], "column_name")?;
        let query = extract_string_literal(&exprs[2], "query")?;
        let limit = extract_limit_literal(&exprs[3])?;

        let request = FullTextSearchRequest::try_new(column_name, query, limit)?;

        let options = args.session().config_options();
        let table_ref =
            parse_table_reference(&table_name, options.sql_parser.enable_ident_normalization)?;
        let resolved = table_ref.resolve(
            &options.catalog.default_catalog,
            &options.catalog.default_schema,
        );

        let Some(catalog) = args
            .session()
            .catalog_list()
            .catalog(resolved.catalog.as_ref())
        else {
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
                    "full_text_search: table '{resolved}' was not pre-resolved in session catalog"
                )
            })??
            .ok_or_else(|| plan_datafusion_err!("Table {resolved} does not exist"))?;

        if let Some(paimon_provider) = provider.downcast_ref::<LakeletPaimonTableProvider>() {
            return Ok(Arc::new(PaimonFullTextSearchTableProvider::try_new(
                paimon_provider,
                request,
            )?));
        }

        not_impl_err!("Full-text search is not supported for table {resolved}")
    }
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
    raw_table_name: &str,
    enable_ident_normalization: bool,
) -> Result<TableReference> {
    let trimmed = raw_table_name.trim();
    if trimmed.is_empty() {
        return plan_err!("full_text_search: table_name must not be empty");
    }
    let object_name = ExtendedParser::parse_table_name(trimmed)?;
    object_name_to_table_reference(object_name, enable_ident_normalization)
}

fn extract_string_literal(expr: &Expr, arg_name: &str) -> Result<String> {
    let Expr::Literal(scalar, _) = expr else {
        return plan_err!("full_text_search: {arg_name} must be a string literal");
    };
    match scalar.try_as_str() {
        Some(Some(value)) => Ok(value.to_string()),
        Some(None) => plan_err!("full_text_search: {arg_name} must not be NULL"),
        None => plan_err!("full_text_search: {arg_name} must be a string literal"),
    }
}

fn extract_limit_literal(expr: &Expr) -> Result<i64> {
    match expr {
        Expr::Literal(scalar, _) => scalar_to_i64(scalar),
        Expr::Negative(inner) => {
            let value = extract_limit_literal(inner)?;
            value
                .checked_neg()
                .ok_or_else(|| plan_datafusion_err!("full_text_search: limit is out of range"))
        }
        _ => plan_err!("full_text_search: limit must be an integer literal"),
    }
}

fn scalar_to_i64(scalar: &ScalarValue) -> Result<i64> {
    match scalar {
        ScalarValue::Int8(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int32(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int64(Some(v)) => Ok(*v),
        ScalarValue::UInt8(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt16(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt32(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v)
            .map_err(|_| plan_datafusion_err!("full_text_search: limit is out of range")),
        ScalarValue::Null
        | ScalarValue::Int8(None)
        | ScalarValue::Int16(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int64(None)
        | ScalarValue::UInt8(None)
        | ScalarValue::UInt16(None)
        | ScalarValue::UInt32(None)
        | ScalarValue::UInt64(None) => plan_err!("full_text_search: limit must not be NULL"),
        _ => plan_err!("full_text_search: limit must be an integer literal"),
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::session::ExtendedSessionContext;
    use datafusion::common::DataFusionError;

    #[tokio::test]
    async fn full_text_search_validates_arguments() {
        let session = ExtendedSessionContext::default();

        for sql in [
            "SELECT * FROM full_text_search()",
            "SELECT * FROM full_text_search('tables', 'table_name', 'rust')",
            "SELECT * FROM full_text_search('tables', 'table_name', 'rust', 10, 'extra')",
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::Plan(_))
                    && err.to_string().contains("requires 4 arguments"),
                "unexpected error for `{sql}`: {err}"
            );
        }

        for sql in [
            "SELECT * FROM full_text_search(concat('a', 'b'), 'table_name', 'rust', 10)",
            "SELECT * FROM full_text_search(123, 'table_name', 'rust', 10)",
            "SELECT * FROM full_text_search(NULL, 'table_name', 'rust', 10)",
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::Plan(_)) && err.to_string().contains("table_name"),
                "unexpected error for `{sql}`: {err}"
            );
        }

        for (sql, expected) in [
            (
                "SELECT * FROM full_text_search('', 'name', 'rust', 10)",
                "table_name must not be empty",
            ),
            (
                "SELECT * FROM full_text_search('variables', '', 'rust', 10)",
                "column_name must not be empty",
            ),
            (
                "SELECT * FROM full_text_search('variables', 'name', '', 10)",
                "query must not be empty",
            ),
            (
                "SELECT * FROM full_text_search('variables', 'name', 'rust', 0)",
                "limit must be a positive integer",
            ),
            (
                "SELECT * FROM full_text_search('variables', 'name', 'rust', -5)",
                "limit must be a positive integer",
            ),
            (
                "SELECT * FROM full_text_search('variables', 'name', 'rust', 'ten')",
                "limit must be an integer literal",
            ),
            (
                "SELECT * FROM full_text_search('variables', 'name', 'rust', NULL)",
                "limit must not be NULL",
            ),
            (
                "SELECT * FROM full_text_search('variables', 123, 'rust', 10)",
                "column_name must be a string literal",
            ),
            (
                "SELECT * FROM full_text_search('variables', 'name', 123, 10)",
                "query must be a string literal",
            ),
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::Plan(_)) && err.to_string().contains(expected),
                "expected `{expected}` for `{sql}`, got: {err}"
            );
        }
    }

    #[tokio::test]
    async fn full_text_search_reports_catalog_table_and_format_errors() {
        let session = ExtendedSessionContext::default();

        let err = session
            .sql("SELECT * FROM full_text_search('missing_catalog.db.tbl', 'col', 'rust', 5)")
            .await
            .unwrap_err();
        assert!(
            matches!(err, DataFusionError::Plan(_))
                && err.to_string().contains("unknown catalog missing_catalog"),
            "unexpected error: {err}"
        );

        let err = session
            .sql("SELECT * FROM full_text_search('internal.information_schema.no_such_table', 'col', 'rust', 5)")
            .await
            .unwrap_err();
        assert!(
            matches!(err, DataFusionError::Plan(_)) && err.to_string().contains("does not exist"),
            "unexpected error: {err}"
        );

        // Supported syntax forms (case-insensitive, CTE, subquery, EXPLAIN)
        // must all resolve the table and reach the capability dispatch check.
        for sql in [
            "SELECT * FROM full_text_search('internal.information_schema.variables', 'name', 'rust', 5)",
            "SELECT * FROM FULL_TEXT_SEARCH('variables', 'name', 'rust', 5)",
            "WITH hits AS (SELECT * FROM Full_Text_Search('information_schema.variables', 'name', 'rust', 5)) SELECT * FROM hits",
            "SELECT * FROM (SELECT * FROM full_text_search('variables', 'name', 'rust', 5)) sub",
            "EXPLAIN SELECT * FROM FULL_TEXT_SEARCH('variables', 'name', 'rust', 5)",
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::NotImplemented(_))
                    && err
                        .to_string()
                        .contains("Full-text search is not supported"),
                "expected NotImplemented for `{sql}`, got: {err}"
            );
        }
    }
}
