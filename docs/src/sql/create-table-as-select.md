# CREATE TABLE AS SELECT

## Synopsis

```text
CREATE TABLE [ IF NOT EXISTS ] table_name
[ PARTITIONED BY (column_name [, column_name ...]) ]
[ USING table_format ]
[ WITH ('key' = 'value' [, 'key' = 'value' ...]) ]
AS query
```

## Description

Create a table from a query and populate it with the result rows. The query
determines the column names and types. Use a column alias to name a computed
column. In `PARTITIONED BY`, use names from the query output.

If the target table already exists, `IF NOT EXISTS` skips the write.

## Supported Catalogs

- [Iceberg Hadoop](../catalogs/iceberg-hadoop.md) — Creates unpartitioned Iceberg tables.
- [Paimon FileSystem](../catalogs/paimon-filesystem.md) — Creates Paimon tables.

## Examples

Create a table containing the order IDs from `sales.orders`.

```sql
CREATE TABLE sales.order_ids AS
SELECT id FROM sales.orders;
```
