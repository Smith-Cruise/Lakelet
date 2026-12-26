use super::{extract_limit_literal, extract_string_literal, resolve_table_provider};
use crate::catalog::FullTextSearchRequest;
use crate::table_format::paimon::LakeletPaimonTableProvider;
use crate::table_format::paimon::udtf::PaimonFullTextSearchTableProvider;
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Result, not_impl_err, plan_err};
use std::sync::Arc;

pub(super) const FULL_TEXT_SEARCH_UDTF_NAME: &str = "full_text_search";
pub(super) const EXPECTED_ARG_COUNT: usize = 4;

/// Stateless table-valued function implementing
/// `full_text_search(table_name, column_name, query, limit)`.
///
/// `ExtendedSessionContext::plan_statement` pre-resolves every `full_text_search`
/// table reference into the session's in-memory `ResolvedCatalogProviderList`
/// before planning, so `call_with_args` reads the cached `TableProvider` directly
/// from `args.session().catalog_list()`.
#[derive(Debug, Default)]
pub(super) struct FullTextSearchTableFunction;

impl TableFunctionImpl for FullTextSearchTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if exprs.len() != EXPECTED_ARG_COUNT {
            return plan_err!(
                "{FULL_TEXT_SEARCH_UDTF_NAME} requires {EXPECTED_ARG_COUNT} arguments: (table_name, column_name, query, limit), got {}",
                exprs.len()
            );
        }

        let table_name =
            extract_string_literal(FULL_TEXT_SEARCH_UDTF_NAME, &exprs[0], "table_name")?;
        let column_name =
            extract_string_literal(FULL_TEXT_SEARCH_UDTF_NAME, &exprs[1], "column_name")?;
        let query = extract_string_literal(FULL_TEXT_SEARCH_UDTF_NAME, &exprs[2], "query")?;
        let limit = extract_limit_literal(FULL_TEXT_SEARCH_UDTF_NAME, &exprs[3])?;

        let request = FullTextSearchRequest::try_new(column_name, query, limit)?;
        let (resolved, provider) =
            resolve_table_provider(FULL_TEXT_SEARCH_UDTF_NAME, args.session(), &table_name)?;

        if let Some(paimon_provider) = provider.downcast_ref::<LakeletPaimonTableProvider>() {
            return Ok(Arc::new(PaimonFullTextSearchTableProvider::try_new(
                paimon_provider,
                request,
            )?));
        }

        not_impl_err!("Full-text search is not supported for table {resolved}")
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
