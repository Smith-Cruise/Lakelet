pub(super) mod full_text_search;
pub(super) mod metastore_ddl;
pub(super) mod table_definition_builder;
pub(super) mod vector_search;

/// Relevance score column appended to ranked search result schemas.
pub const SEARCH_SCORE_COLUMN: &str = "_score";
