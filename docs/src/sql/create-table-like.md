# CREATE TABLE LIKE

## Synopsis

```text
CREATE TABLE [ IF NOT EXISTS ] table_name LIKE source_table
[ PARTITIONED BY (column_name [, column_name ...]) ]
[ USING table_format ]
[ WITH ('key' = 'value' [, 'key' = 'value' ...]) ]
```

## Description

Create an empty table with the source table's column names, types and
nullability. The target catalog supplies the default table format. Use
`PARTITIONED BY`, `USING` and `WITH` to specify the new table's partitioning,
format and properties.

If the target table already exists, `IF NOT EXISTS` keeps its definition and data.

## Supported Catalogs

- [Iceberg Hadoop](../catalogs/iceberg-hadoop.md) — Creates unpartitioned Iceberg tables.
- [Paimon FileSystem](../catalogs/paimon-filesystem.md) — Creates Paimon tables.

## Examples

Create an empty staging table with the same columns as `sales.orders`.

```sql
CREATE TABLE sales.staged_orders LIKE sales.orders;
```
