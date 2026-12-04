# DROP SCHEMA

## Synopsis

```text
DROP SCHEMA [ IF EXISTS ] [ catalog. ]schema_name [ CASCADE | RESTRICT ]
```

## Description

Drop a schema from the current catalog, or use `catalog.schema` to select
another catalog. By default, the schema must be empty. `RESTRICT` makes that
requirement explicit. `CASCADE` drops the schema and its tables.

`IF EXISTS` skips a missing schema. An existing, nonempty schema still
requires `CASCADE`.

## Supported Catalogs

- [HMS](../catalogs/hms.md) — `CASCADE` drops all tables and views in the schema, deleting managed table data while preserving external table files. The schema directory is deleted only if it is empty.
- [Glue](../catalogs/glue.md) — `CASCADE` drops all tables and views in the schema, deleting managed table data while preserving external table files. The schema directory is deleted only if it is empty.
- [Iceberg Hadoop](../catalogs/iceberg-hadoop.md) — `CASCADE` also deletes the tables and data in that schema.
- [Paimon FileSystem](../catalogs/paimon-filesystem.md) — `CASCADE` also deletes the data in those tables.

## Examples

This command removes `scratch` only if it exists and is empty.

```sql
DROP SCHEMA IF EXISTS paimon_local.scratch RESTRICT;
```
