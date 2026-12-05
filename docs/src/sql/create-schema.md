# CREATE SCHEMA

## Synopsis

```text
CREATE SCHEMA [ IF NOT EXISTS ] [ catalog. ]schema_name
    [ WITH (LOCATION = 'path') ]
```

## Description

Create a schema in the current catalog, or use `catalog.schema` to select
another catalog. If the schema already exists, the statement fails unless
you specify `IF NOT EXISTS`.

## Supported Catalogs

- [HMS](../catalogs/hms.md) — Accepts an optional `LOCATION`. When omitted, the metastore assigns the database location using its warehouse configuration.
- [Glue](../catalogs/glue.md) — Accepts an optional `LOCATION`. When omitted, the database is created without a location.
- [Iceberg Hadoop](../catalogs/iceberg-hadoop.md)
- [Paimon FileSystem](../catalogs/paimon-filesystem.md)

## Examples

```sql
CREATE SCHEMA hms_prod.web WITH (LOCATION = 'hdfs://namenode:8080/hive/data/web');
CREATE SCHEMA glue_prod.web WITH (LOCATION = 's3://my-bucket/web');
```

```sql
CREATE SCHEMA IF NOT EXISTS paimon_local.sales;
```

After selecting the catalog with [USE](use.md), the schema name alone is enough.

```sql
USE CATALOG paimon_local;
CREATE SCHEMA IF NOT EXISTS sales;
```
