# CREATE TABLE

## Synopsis

```text
CREATE TABLE [ IF NOT EXISTS ] table_name (
    column_definition [, column_definition ...]
    [, PRIMARY KEY (column_name [, column_name ...]) ]
)
[ PARTITIONED BY (column_name [, column_name ...]) ]
[ USING table_format ]
[ WITH ('key' = 'value' [, 'key' = 'value' ...]) ]
```

Each column definition names a column and its type.

```text
column_name data_type [ NULL | NOT NULL ] [ COMMENT 'text' ] [ PRIMARY KEY ]
```

## Description

Create a table in an existing schema. An unqualified table name uses the
current catalog and schema. If the table already exists, `IF NOT EXISTS`
keeps its definition and data.

`USING table_format` selects the format of the new table. You can omit
`USING` when the target catalog has a default table format. Use `WITH` to
set [table format options](#table-format-options). Single-quote both keys
and values, including numeric and Boolean values.

Columns are nullable by default. Declare a primary key on a single column or
as a table constraint for one or more columns. A table can have one primary
key. Its columns are non-nullable and cannot be declared `NULL`. In
`PARTITIONED BY`, list column names from the table definition.

To create the same table from another table's schema, use [CREATE TABLE LIKE](create-table-like.md).
To create a table from a query, use [CREATE TABLE AS SELECT](create-table-as-select.md).

## Supported Catalogs

- [Iceberg Hadoop](../catalogs/iceberg-hadoop.md) — Creates unpartitioned Iceberg tables.
- [Paimon FileSystem](../catalogs/paimon-filesystem.md) — Creates tables under its configured warehouse and defaults to `USING PAIMON`.

## Examples

In the current catalog, create an `orders` table in the
[sales schema](create-schema.md) and partition it by order day.

```sql
CREATE TABLE sales.orders (
    id INT,
    order_day STRING,
    PRIMARY KEY (id, order_day)
)
PARTITIONED BY (order_day);
```

## Table Format Options

### Paimon

Use `WITH ('key' = 'value', ...)` to set Paimon table properties. Lakelet uses
`WITH` rather than `TBLPROPERTIES`, and passes properties through directly to
Paimon. This example creates a primary-key table with two fixed buckets and
Parquet data files.

```sql
CREATE TABLE paimon_local.sales.bucketed_orders (id INT PRIMARY KEY, order_day STRING)
USING PAIMON
WITH ('bucket' = '2', 'file.format' = 'parquet');
```

See the [Paimon Rust table options reference](https://paimon.apache.org/docs/rust/sql/#table-options)
for supported options, defaults, and restrictions.
