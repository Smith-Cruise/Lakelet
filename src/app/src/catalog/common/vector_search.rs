use datafusion::common::{Result, plan_err};

/// Format-neutral request for a vector search table scan.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorSearchRequest {
    pub column: String,
    pub query: Vec<f32>,
    pub limit: usize,
}

impl VectorSearchRequest {
    pub fn try_new(column: impl Into<String>, query: Vec<f32>, limit: i64) -> Result<Self> {
        let column = column.into();
        if column.trim().is_empty() {
            return plan_err!("vector_search: column_name must not be empty");
        }
        if query.is_empty() {
            return plan_err!("vector_search: query_vector must not be empty");
        }
        if query.iter().any(|value| !value.is_finite()) {
            return plan_err!("vector_search: query_vector elements must be finite numbers");
        }
        if limit <= 0 {
            return plan_err!("vector_search: limit must be a positive integer");
        }
        if limit > i64::from(i32::MAX) {
            return plan_err!("vector_search: limit is out of range");
        }
        let limit = usize::try_from(limit).map_err(|_| {
            datafusion::common::plan_datafusion_err!(
                "vector_search: limit must be a positive integer"
            )
        })?;
        Ok(Self {
            column,
            query,
            limit,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::DataFusionError;

    #[test]
    fn test_vector_search_request_accepts_valid_inputs() {
        let request = VectorSearchRequest::try_new("embedding", vec![1.0, -0.5, 0.0], 10).unwrap();
        assert_eq!(request.column, "embedding");
        assert_eq!(request.query, vec![1.0, -0.5, 0.0]);
        assert_eq!(request.limit, 10);
    }

    #[test]
    fn test_vector_search_request_rejects_invalid_inputs() {
        for (column, query, limit, expected) in [
            ("", vec![1.0], 10, "column_name must not be empty"),
            ("   ", vec![1.0], 10, "column_name must not be empty"),
            ("embedding", vec![], 10, "query_vector must not be empty"),
            (
                "embedding",
                vec![1.0, f32::NAN],
                10,
                "query_vector elements must be finite numbers",
            ),
            (
                "embedding",
                vec![f32::INFINITY],
                10,
                "query_vector elements must be finite numbers",
            ),
            (
                "embedding",
                vec![f32::NEG_INFINITY],
                10,
                "query_vector elements must be finite numbers",
            ),
            (
                "embedding",
                vec![1.0],
                0,
                "limit must be a positive integer",
            ),
            (
                "embedding",
                vec![1.0],
                -5,
                "limit must be a positive integer",
            ),
            (
                "embedding",
                vec![1.0],
                i64::from(i32::MAX) + 1,
                "limit is out of range",
            ),
        ] {
            let error = VectorSearchRequest::try_new(column, query, limit).unwrap_err();
            assert!(matches!(error, DataFusionError::Plan(_)), "{error}");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }
}
