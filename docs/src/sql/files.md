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

- When `path` points to a directory (for example `'data/events/'` or
  `'s3://my-bucket/events/'`), Lakelet infers the format from the files in that
  directory and reads matching data files. Use a glob pattern such as
  `'s3://my-bucket/events/*.parquet'` when a directory also contains other
  files (for example `_SUCCESS` markers).
- Partition directories using `key=value/` segments (for example
  `dt=2026-01-01/`) are exposed automatically as partition columns.
- Glob patterns (`*`, `?`, `[...]`) can be used on both local paths and remote
  storage URLs to select a subset of files.

## Supported File Formats

The file format is inferred from the file extension:

| Format | Extensions | Notes |
| --- | --- | --- |
| Parquet | `.parquet` | Internal compression supported automatically. |
| ORC | `.orc` | Internal compression supported automatically. |
| CSV | `.csv` | Supports `.gz`, `.bz2`, `.xz`, and `.zst` compression suffixes. |
| JSON | `.json`, `.ndjson` | Line-delimited JSON; supports `.gz`, `.bz2`, `.xz`, and `.zst` compression suffixes. |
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
