# FILES

## Synopsis

```text
SELECT ...
FROM files('path')
[WHERE ...]
[ORDER BY ...]
[LIMIT ...]
```

## Description

Query files, directories, or glob patterns directly without creating a table
first.

- `path`: Target file, directory, or glob pattern as a single-quoted string
  literal. Local files can be specified either as an explicit `file://` URI
  (for example `'file:///data/users.parquet'`) or as a plain local path without
  a scheme—absolute (for example `'/data/users.parquet'`) or relative to the
  current working directory (for example `'events.orc'`). Remote object-store
  locations use `s3://`, `s3a://`, `oss://`, or `hdfs://` URIs, with
  credentials and endpoints resolved from the top-level
  [Storage](../storage.md) configuration.

File format and schema are inferred automatically from the matched files:

- The first matching file determines the format and compression suffix for
  the scan. If a directory contains both `.csv` and `.csv.gz` files, query
  `'*.csv'` and `'*.csv.gz'` separately. Use a pattern such as
  `'s3://my-bucket/events/*.parquet'` to exclude markers like `_SUCCESS`.
- Partition directories using `key=value/` segments (for example
  `dt=2026-01-01/`) are exposed automatically as partition columns.
- Use glob patterns (`*`, `?`, `[...]`) in file names on local or remote
  storage. To select partitions, use `WHERE` on the partition columns.

## Supported File Formats

The file format is inferred from the file extension:

| Format | Extensions | Notes |
| --- | --- | --- |
| Parquet | `.parquet` | Internal compression supported automatically. |
| ORC | `.orc` | Internal compression supported automatically. |
| CSV | `.csv` | Supports `.gz`, `.bz2`, `.xz`, and `.zst` compression suffixes. |
| JSON | `.json` | Line-delimited JSON with optional `.gz`, `.bz2`, `.xz`, or `.zst` compression. |
| Avro | `.avro` | |
| Arrow IPC | `.arrow` | |

## Examples

Query local Parquet and ORC files using either a `file://` URI or a plain
local path:

```sql
-- Explicit file:// URI
SELECT id, name
FROM files('file:///data/users.parquet')
WHERE id > 100
LIMIT 20;

-- Plain absolute or relative local path
SELECT id, name
FROM files('/data/users.parquet')
WHERE id > 100
LIMIT 20;

SELECT event_type, count(*) AS cnt
FROM files('events.orc')
GROUP BY event_type;
```

Query a partitioned directory on S3 using a glob pattern:

```sql
SELECT dt, count(*) AS rows
FROM files('s3://analytics-lake/events/*.parquet')
WHERE dt >= '2026-01-01'
GROUP BY dt
ORDER BY dt;
```

Join data from files with a catalog table or create a managed table from files:

```sql
SELECT f.user_id, u.email, f.amount
FROM files('s3://analytics-lake/orders.orc') AS f
JOIN hms_catalog.analytics.users AS u
  ON f.user_id = u.id;

CREATE TABLE paimon_local.analytics.orders_import
USING paimon
AS
SELECT * FROM files('s3://analytics-lake/orders/*.parquet');
```
