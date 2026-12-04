# DROP VIEW

## Synopsis

```text
DROP VIEW [ IF EXISTS ] [ [ catalog. ]schema. ]view_name
```

## Description

Drop a persistent view from the catalog. The tables referenced by the view
remain available. Use `IF EXISTS` to skip a missing view. If the name refers
to a table type, the statement returns an error even with `IF EXISTS`.

## Supported Catalogs

- [HMS](../catalogs/hms.md)
- [Glue](../catalogs/glue.md)

## Examples

```sql
DROP VIEW IF EXISTS sales.daily_orders;
```
