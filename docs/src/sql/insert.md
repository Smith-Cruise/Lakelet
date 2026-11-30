# INSERT

## Synopsis

```text
INSERT INTO table_name [ (column_name [, column_name ...]) ] source
INSERT OVERWRITE table_name [ (column_name [, column_name ...]) ] source

source = VALUES (expression [, expression ...]) [, (expression [, expression ...]) ...]
       | query
```

## Description

Write rows to an existing table from a `VALUES` list or a query. The target
column list specifies which column receives each input value. Without a
column list, values follow the table's column order. The result includes a
`count` of the rows written.

## Supported Catalogs

| Catalogs | Table format | `INSERT INTO` | `INSERT OVERWRITE` |
| --- | --- | --- | --- |
| [Iceberg Hadoop](../catalogs/iceberg-hadoop.md), [Iceberg REST](../catalogs/iceberg-rest.md) | Iceberg | Appends rows. | Unsupported. |
| [Paimon FileSystem](../catalogs/paimon-filesystem.md), [HMS](../catalogs/hms.md), [Glue](../catalogs/glue.md) | [Paimon](../table-formats/paimon.md#supported-operations) | Writes rows using the table's configured merge behavior. | Replaces each partition present in the input. For an unpartitioned table, replaces all rows. |
| [HMS](../catalogs/hms.md), [Glue](../catalogs/glue.md) | [Delta Lake](../table-formats/delta-lake.md#supported-operations) | Appends rows. | Replaces all rows in the table. |

## Examples

These two orders go into different partitions of the [example table](create-table.md).

```sql
INSERT INTO paimon_local.sales.orders (id, order_day)
VALUES (1, '2026-01-01'), (2, '2026-01-02');
```

Replace the January 1 partition with one row from a query. The January 2
order is still in the table.

```sql
INSERT OVERWRITE paimon_local.sales.orders (id, order_day)
SELECT 3, '2026-01-01';
```
