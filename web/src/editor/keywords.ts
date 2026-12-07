import { completeFromList, ifNotIn, type CompletionSource } from "@codemirror/autocomplete";

// Complete one word at a time so the same keyword works across statements.
const KEYWORDS = [
  "SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT", "OFFSET",
  "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "ON", "USING",
  "AS", "AND", "OR", "NOT", "IN", "IS", "NULL", "DISTINCT", "ALL",
  "UNION", "EXCEPT", "INTERSECT",
  "CASE", "WHEN", "THEN", "ELSE", "END", "CAST", "WITH", "RECURSIVE",
  "BETWEEN", "LIKE", "ILIKE", "EXISTS", "ASC", "DESC", "NULLS", "FIRST", "LAST",
  "TRUE", "FALSE", "INTERVAL", "OVER", "PARTITION", "ROWS", "RANGE",
  "UNBOUNDED", "PRECEDING", "FOLLOWING", "CURRENT", "ROW", "FILTER", "QUALIFY", "UNNEST", "LATERAL",
  "INSERT", "INTO", "VALUES", "OVERWRITE", "CREATE", "DROP", "IF", "CASCADE", "RESTRICT",
  "CATALOG", "SCHEMA", "TABLE", "VIEW", "EXTERNAL", "LOCATION", "PARTITIONED", "PRIMARY", "KEY", "COMMENT",
  "SHOW", "CATALOGS", "SCHEMAS", "TABLES", "COLUMNS", "VARIABLES", "DESCRIBE", "EXPLAIN", "ANALYZE",
  "USE", "CALL", "SET", "COPY",
  // Type names, for CAST and column definitions.
  "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "VARCHAR", "TEXT", "BOOLEAN",
  "DOUBLE", "FLOAT", "DECIMAL", "DATE", "TIME", "TIMESTAMP", "STRING",
];

export const sqlKeywords: CompletionSource = ifNotIn(
  ["QuotedIdentifier", "String", "LineComment", "BlockComment", "."],
  completeFromList(KEYWORDS.map((label) => ({ label, type: "keyword" }))),
);
