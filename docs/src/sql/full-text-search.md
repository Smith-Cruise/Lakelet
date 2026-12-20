# FULL TEXT SEARCH

## Synopsis

```text
SELECT ... [, _score]
FROM full_text_search('table_name', 'column_name', 'query', limit)
[WHERE ...]
[ORDER BY ...]
[LIMIT ...]
```

## Description

Query a table's full-text inverted index and return up to `limit` top-ranked
rows ordered by relevance.

- `table_name`: Target table as a single-quoted string literal. Use
  `'catalog.schema.table'` to identify the table explicitly; shorter names use
  the current catalog and schema.
- `column_name`: Indexed string column as a single-quoted string literal.
- `query`: Non-empty search query as a single-quoted string literal. Plain text
  keywords and format-native structured query syntax are passed through to the
  table format's full-text index.
- `limit`: Positive integer literal specifying the maximum number of matched
  rows to return.

The output contains all columns of the target table followed by a non-null
`_score` (`FLOAT`) column representing the relevance score, ordered by
`_score DESC`. Tables that already define a column named `_score` are not
supported.

For Paimon tables, create and drop full-text indexes with
[`CALL PROCEDURE`](call-procedure.md) (`paimon.create_global_index` and
`paimon.drop_global_index`). See the
[Paimon Rust procedure reference](https://paimon.apache.org/docs/rust/sql/#procedures)
and [Paimon Rust table options](https://paimon.apache.org/docs/rust/sql/#table-options)
for up-to-date index options, tokenizers, and query options.

## Supported Catalogs

- [Paimon FileSystem](../catalogs/paimon-filesystem.md)

## Examples

Create a Paimon table, insert sample rows, and build a full-text index on the
`content` column:

```sql
CREATE TABLE paimon_local.docs.articles (
  id INT,
  title VARCHAR,
  content VARCHAR,
  dt VARCHAR
)
PARTITIONED BY (dt)
WITH (
  'row-tracking.enabled' = 'true',
  'data-evolution.enabled' = 'true',
  'bucket' = '-1'
);

INSERT INTO paimon_local.docs.articles (id, title, content, dt) VALUES
  (1, 'Lakehouse Guide', 'lakelet query engine for data lakes', '2026-01-01'),
  (2, 'Search Overview', 'full text inverted index search in paimon', '2026-01-02');

CALL paimon.create_global_index(
  table => 'paimon_local.docs.articles',
  index_column => 'content',
  index_type => 'full-text'
);
```

Search the indexed column and return the top 10 matches with their relevance
scores:

```sql
SELECT id, title, _score
FROM full_text_search('paimon_local.docs.articles', 'content', 'inverted index', 10);
```

Combine `full_text_search` with `WHERE` filters, projections, or outer `LIMIT`:

```sql
SELECT id, title, _score
FROM full_text_search('articles', 'content', 'query engine', 5)
WHERE dt = '2026-01-01'
ORDER BY _score DESC;
```

Remove the full-text index when it is no longer needed:

```sql
CALL paimon.drop_global_index(
  table => 'paimon_local.docs.articles',
  index_column => 'content',
  index_type => 'full-text'
);
```
