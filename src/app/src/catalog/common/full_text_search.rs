use datafusion::common::{Result, plan_err};

/// Relevance score column appended to every `full_text_search` result schema.
pub const FULL_TEXT_SCORE_COLUMN: &str = "_score";

/// Format-neutral request for a full-text search table scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullTextSearchRequest {
    pub column: String,
    pub query: String,
    pub limit: usize,
}

impl FullTextSearchRequest {
    pub fn try_new(
        column: impl Into<String>,
        query: impl Into<String>,
        limit: i64,
    ) -> Result<Self> {
        let column = column.into();
        if column.trim().is_empty() {
            return plan_err!("full_text_search: column_name must not be empty");
        }
        let query = query.into();
        if query.is_empty() {
            return plan_err!("full_text_search: query must not be empty");
        }
        if limit <= 0 {
            return plan_err!("full_text_search: limit must be a positive integer");
        }
        let limit = usize::try_from(limit).map_err(|_| {
            datafusion::common::plan_datafusion_err!(
                "full_text_search: limit must be a positive integer"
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
    fn test_full_text_search_request_accepts_plain_and_json_queries() {
        let plain = FullTextSearchRequest::try_new("content", "data lake", 10).unwrap();
        assert_eq!(plain.column, "content");
        assert_eq!(plain.query, "data lake");
        assert_eq!(plain.limit, 10);

        let json = FullTextSearchRequest::try_new(
            "content",
            r#"{"phrase":{"query":"inverted index","slop":1}}"#,
            5,
        )
        .unwrap();
        assert_eq!(
            json.query,
            r#"{"phrase":{"query":"inverted index","slop":1}}"#
        );
        assert_eq!(json.limit, 5);
    }

    #[test]
    fn test_full_text_search_request_rejects_invalid_inputs() {
        for (column, query, limit, expected) in [
            ("", "hello", 10, "column_name must not be empty"),
            ("   ", "hello", 10, "column_name must not be empty"),
            ("content", "", 10, "query must not be empty"),
            ("content", "hello", 0, "limit must be a positive integer"),
            ("content", "hello", -5, "limit must be a positive integer"),
        ] {
            let error = FullTextSearchRequest::try_new(column, query, limit).unwrap_err();
            assert!(matches!(error, DataFusionError::Plan(_)), "{error}");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }
}
