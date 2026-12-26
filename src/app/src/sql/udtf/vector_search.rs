use super::{extract_limit_literal, extract_string_literal, resolve_table_provider};
use crate::catalog::VectorSearchRequest;
use crate::table_format::paimon::LakeletPaimonTableProvider;
use crate::table_format::paimon::udtf::PaimonVectorSearchTableProvider;
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::DataType as ArrowDataType;
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Result, ScalarValue, not_impl_err, plan_datafusion_err, plan_err};
use datafusion::logical_expr::Expr;
use std::sync::Arc;

pub(super) const VECTOR_SEARCH_UDTF_NAME: &str = "vector_search";
pub(super) const EXPECTED_ARG_COUNT: usize = 4;

/// Stateless table-valued function implementing
/// `vector_search(table_name, column_name, query_vector, limit)`.
///
/// `ExtendedSessionContext::plan_statement` pre-resolves every `vector_search`
/// table reference into the session's in-memory `ResolvedCatalogProviderList`
/// before planning, so `call_with_args` reads the cached `TableProvider` directly
/// from `args.session().catalog_list()`.
#[derive(Debug, Default)]
pub(super) struct VectorSearchTableFunction;

impl TableFunctionImpl for VectorSearchTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if exprs.len() != EXPECTED_ARG_COUNT {
            return plan_err!(
                "{VECTOR_SEARCH_UDTF_NAME} requires {EXPECTED_ARG_COUNT} arguments: (table_name, column_name, query_vector, limit), got {}",
                exprs.len()
            );
        }

        let table_name = extract_string_literal(VECTOR_SEARCH_UDTF_NAME, &exprs[0], "table_name")?;
        let column_name =
            extract_string_literal(VECTOR_SEARCH_UDTF_NAME, &exprs[1], "column_name")?;
        let query_vector = extract_query_vector(&exprs[2])?;
        let limit = extract_limit_literal(VECTOR_SEARCH_UDTF_NAME, &exprs[3])?;

        let request = VectorSearchRequest::try_new(column_name, query_vector, limit)?;
        let (resolved, provider) =
            resolve_table_provider(VECTOR_SEARCH_UDTF_NAME, args.session(), &table_name)?;

        if let Some(paimon_provider) = provider.downcast_ref::<LakeletPaimonTableProvider>() {
            return Ok(Arc::new(PaimonVectorSearchTableProvider::try_new(
                paimon_provider,
                request,
            )?));
        }

        not_impl_err!("Vector search is not supported for table {resolved}")
    }
}

/// Extracts a non-empty query vector from a SQL array literal expression.
///
/// DataFusion runs `ExprSimplifier` on UDTF arguments before `call_with_args`,
/// folding constant `[...]`, `ARRAY[...]`, and `make_array(...)` expressions to
/// list literals while leaving non-constant or programmatic `make_array`
/// expressions unsimplified.
fn extract_query_vector(expr: &Expr) -> Result<Vec<f32>> {
    extract_query_scalars(expr)?
        .into_iter()
        .map(|scalar| scalar_to_f32(&scalar))
        .collect()
}

fn extract_query_scalars(expr: &Expr) -> Result<Vec<ScalarValue>> {
    match expr {
        Expr::ScalarFunction(func) if func.name() == "make_array" => {
            if func.args.is_empty() {
                return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must not be empty");
            }
            func.args.iter().map(extract_vector_scalar).collect()
        }
        Expr::Cast(cast) => match cast.field.data_type() {
            ArrowDataType::List(field)
            | ArrowDataType::LargeList(field)
            | ArrowDataType::FixedSizeList(field, _)
                if field.data_type().is_numeric() =>
            {
                extract_query_scalars(&cast.expr)?
                    .into_iter()
                    .map(|scalar| {
                        scalar
                            .cast_to(field.data_type())
                            .map_err(|err| plan_datafusion_err!("{VECTOR_SEARCH_UDTF_NAME}: {err}"))
                    })
                    .collect()
            }
            _ => plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must be an array literal"),
        },
        Expr::Literal(scalar, _) => extract_literal_array(scalar),
        _ => plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must be an array literal"),
    }
}

fn extract_literal_array(scalar: &ScalarValue) -> Result<Vec<ScalarValue>> {
    let values = match scalar {
        ScalarValue::Null => {
            return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must not be NULL");
        }
        ScalarValue::List(array) => {
            if array.is_null(0) {
                return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must not be NULL");
            }
            array.value(0)
        }
        ScalarValue::LargeList(array) => {
            if array.is_null(0) {
                return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must not be NULL");
            }
            array.value(0)
        }
        ScalarValue::FixedSizeList(array) => {
            if array.is_null(0) {
                return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must not be NULL");
            }
            array.value(0)
        }
        _ => {
            return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must be an array literal");
        }
    };

    if values.is_empty() {
        return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector must not be empty");
    }

    (0..values.len())
        .map(|index| ScalarValue::try_from_array(values.as_ref(), index))
        .collect()
}

fn extract_vector_scalar(expr: &Expr) -> Result<ScalarValue> {
    match expr {
        Expr::Literal(scalar, _) => {
            validate_numeric_scalar(scalar)?;
            Ok(scalar.clone())
        }
        Expr::Negative(inner) => extract_vector_scalar(inner)?
            .arithmetic_negate()
            .map_err(|err| plan_datafusion_err!("{VECTOR_SEARCH_UDTF_NAME}: {err}")),
        Expr::Cast(cast) if cast.field.data_type().is_numeric() => {
            extract_vector_scalar(&cast.expr)?
                .cast_to(cast.field.data_type())
                .map_err(|err| plan_datafusion_err!("{VECTOR_SEARCH_UDTF_NAME}: {err}"))
        }
        _ => plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector elements must be numeric literals"),
    }
}

fn validate_numeric_scalar(scalar: &ScalarValue) -> Result<()> {
    if scalar.is_null() {
        return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector elements must not be NULL");
    }
    if !scalar.data_type().is_numeric() {
        return plan_err!(
            "{VECTOR_SEARCH_UDTF_NAME}: query_vector elements must be numeric literals"
        );
    }
    Ok(())
}

fn scalar_to_f32(scalar: &ScalarValue) -> Result<f32> {
    validate_numeric_scalar(scalar)?;
    let ScalarValue::Float32(Some(value)) = scalar
        .cast_to(&ArrowDataType::Float32)
        .map_err(|err| plan_datafusion_err!("{VECTOR_SEARCH_UDTF_NAME}: {err}"))?
    else {
        return plan_err!("{VECTOR_SEARCH_UDTF_NAME}: query_vector elements must not be NULL");
    };
    if !value.is_finite() {
        return plan_err!(
            "{VECTOR_SEARCH_UDTF_NAME}: query_vector elements must be finite numbers"
        );
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use crate::sql::session::ExtendedSessionContext;
    use datafusion::common::DataFusionError;

    #[tokio::test]
    async fn vector_search_validates_arguments() {
        let session = ExtendedSessionContext::default();

        for sql in [
            "SELECT * FROM vector_search()",
            "SELECT * FROM vector_search('tables', 'table_name', [1.0, 0.0])",
            "SELECT * FROM vector_search('tables', 'table_name', [1.0, 0.0], 10, 'extra')",
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::Plan(_))
                    && err.to_string().contains("requires 4 arguments"),
                "unexpected error for `{sql}`: {err}"
            );
        }

        for sql in [
            "SELECT * FROM vector_search(concat('a', 'b'), 'table_name', [1.0, 0.0], 10)",
            "SELECT * FROM vector_search(123, 'table_name', [1.0, 0.0], 10)",
            "SELECT * FROM vector_search(NULL, 'table_name', [1.0, 0.0], 10)",
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::Plan(_)) && err.to_string().contains("table_name"),
                "unexpected error for `{sql}`: {err}"
            );
        }

        for (sql, expected) in [
            (
                "SELECT * FROM vector_search('', 'name', [1.0, 0.0], 10)",
                "table_name must not be empty",
            ),
            (
                "SELECT * FROM vector_search('variables', '', [1.0, 0.0], 10)",
                "column_name must not be empty",
            ),
            (
                "SELECT * FROM vector_search('variables', 123, [1.0, 0.0], 10)",
                "column_name must be a string literal",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', NULL, 10)",
                "query_vector must not be NULL",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', '[1.0, 0.0]', 10)",
                "query_vector must be an array literal",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', 'not_an_array', 10)",
                "query_vector must be an array literal",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', 123, 10)",
                "query_vector must be an array literal",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [], 10)",
                "query_vector must not be empty",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', make_array(), 10)",
                "query_vector must not be empty",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [1.0, NULL], 10)",
                "query_vector elements must not be NULL",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', ['a', 'b'], 10)",
                "query_vector elements must be numeric literals",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [true, false], 10)",
                "query_vector elements must be numeric literals",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', ['1.0', '2.0'], 10)",
                "query_vector elements must be numeric literals",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [random(), 1.0], 10)",
                "query_vector elements must be numeric literals",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [1e300], 10)",
                "query_vector elements must be finite numbers",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [1.0, 0.0], 0)",
                "limit must be a positive integer",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [1.0, 0.0], -5)",
                "limit must be a positive integer",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [1.0, 0.0], 2147483648)",
                "limit is out of range",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [1.0, 0.0], 'ten')",
                "limit must be an integer literal",
            ),
            (
                "SELECT * FROM vector_search('variables', 'name', [1.0, 0.0], NULL)",
                "limit must not be NULL",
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
    async fn vector_search_reports_catalog_table_and_format_errors() {
        let session = ExtendedSessionContext::default();

        let err = session
            .sql("SELECT * FROM vector_search('missing_catalog.db.tbl', 'col', [1.0, 0.0], 5)")
            .await
            .unwrap_err();
        assert!(
            matches!(err, DataFusionError::Plan(_))
                && err.to_string().contains("unknown catalog missing_catalog"),
            "unexpected error: {err}"
        );

        let err = session
            .sql("SELECT * FROM vector_search('internal.information_schema.no_such_table', 'col', [1.0, 0.0], 5)")
            .await
            .unwrap_err();
        assert!(
            matches!(err, DataFusionError::Plan(_)) && err.to_string().contains("does not exist"),
            "unexpected error: {err}"
        );

        // Supported syntax forms (case-insensitive, ARRAY[...], make_array, negative/cast,
        // CTE, subquery, EXPLAIN, and combined with full_text_search) must all resolve the
        // table and reach the capability dispatch check.
        for sql in [
            "SELECT * FROM vector_search('internal.information_schema.variables', 'name', [1.0, -0.5, 0], 5)",
            "SELECT * FROM VECTOR_SEARCH('variables', 'name', ARRAY[CAST(1.0 AS FLOAT), -(0.5)], 5)",
            "SELECT * FROM vector_search('variables', 'name', [CAST(1 AS INT), 2, CAST(1.5 AS DECIMAL(4, 2))], 5)",
            "WITH hits AS (SELECT * FROM Vector_Search('information_schema.variables', 'name', make_array(1.0, 0.0), 5)) SELECT * FROM hits",
            "SELECT * FROM (SELECT * FROM vector_search('variables', 'name', [1.0, 0.0], 5)) sub",
            "EXPLAIN SELECT * FROM VECTOR_SEARCH('variables', 'name', [1.0, 0.0], 5)",
            "SELECT * FROM vector_search('variables', 'name', [1.0, 0.0], 5) UNION ALL SELECT * FROM full_text_search('variables', 'name', 'rust', 5)",
        ] {
            let err = session.sql(sql).await.unwrap_err();
            assert!(
                matches!(err.find_root(), DataFusionError::NotImplemented(_))
                    && err.to_string().contains("Vector search is not supported"),
                "expected NotImplemented for `{sql}`, got: {err}"
            );
        }
    }
}
