# VECTOR SEARCH

## Synopsis

```text
SELECT ... [, _score]
FROM vector_search('table_name', 'column_name', [v1, v2, ...], limit)
[WHERE ...]
[ORDER BY ...]
[LIMIT ...]
```

## Description

Query a table's vector index and return up to `limit` top-ranked rows ordered by
similarity.

- `table_name`: Target table as a single-quoted string literal. Use
  `'catalog.schema.table'` to identify the table explicitly; shorter names use
  the current catalog and schema.
- `column_name`: Indexed `ARRAY<FLOAT>` (or vector) column as a single-quoted
  string literal.
- `query_vector`: Non-empty SQL array literal of finite numbers (for example
  `[1.0, 0.0, 0.5]`, `ARRAY[1.0, 0.0, 0.5]`, or `make_array(1.0, 0.0, 0.5)`).
- `limit`: Positive integer literal specifying the maximum number of matched
  rows to return.

The output contains all columns of the target table followed by a non-null
`_score` (`FLOAT`) column representing the similarity score, ordered by
`_score DESC` (higher scores always indicate greater similarity regardless of
the index's distance metric). Tables that already define a column named
`_score` are not supported.

For Paimon tables, create and drop vector indexes with
[`CALL PROCEDURE`](call-procedure.md) (`paimon.create_global_index` and
`paimon.drop_global_index`). See the
[Paimon Rust procedure reference](https://paimon.apache.org/docs/rust/sql/#procedures)
and [Paimon Rust table options](https://paimon.apache.org/docs/rust/sql/#table-options)
for up-to-date index types (`ivf-flat`, `ivf-pq`, `ivf-sq`, `ivf-rq`,
`diskann`), distance metrics, and tuning options.

## Supported Table Formats

- [Paimon](../table-formats/paimon.md)

## Examples

Create a Paimon table, insert sample embeddings, and build an `ivf-flat` vector
index on the `embedding` column:

```sql
CREATE TABLE paimon_local.docs.articles (
  id INT,
  title VARCHAR,
  embedding ARRAY<FLOAT>,
  dt VARCHAR
)
PARTITIONED BY (dt)
WITH (
  'row-tracking.enabled' = 'true',
  'data-evolution.enabled' = 'true',
  'bucket' = '-1'
);

INSERT INTO paimon_local.docs.articles (id, title, embedding, dt) VALUES
  (1, 'Lakehouse Guide', [1.0, 0.0, 0.0], '2026-01-01'),
  (2, 'Vector Overview', [0.8, 0.2, 0.0], '2026-01-01'),
  (3, 'Query Tuning', [0.0, 1.0, 0.0], '2026-01-02');

CALL paimon.create_global_index(
  table => 'paimon_local.docs.articles',
  index_column => 'embedding',
  index_type => 'ivf-flat',
  options => 'ivf-flat.dimension=3,ivf-flat.distance.metric=cosine'
);
```

Search the indexed column and return the top 10 nearest matches with their
similarity scores:

```sql
SELECT id, title, _score
FROM vector_search('paimon_local.docs.articles', 'embedding', [1.0, 0.0, 0.0], 10);
```

Combine `vector_search` with `WHERE` filters, projections, or outer `LIMIT`:

```sql
SELECT id, title, _score
FROM vector_search('articles', 'embedding', [1.0, 0.0, 0.0], 5)
WHERE dt = '2026-01-01'
ORDER BY _score DESC;
```

Remove the vector index when it is no longer needed:

```sql
CALL paimon.drop_global_index(
  table => 'paimon_local.docs.articles',
  index_column => 'embedding',
  index_type => 'ivf-flat'
);
```
