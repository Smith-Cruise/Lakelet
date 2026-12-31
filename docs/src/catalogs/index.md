---
icon: lucide/database
---

# Catalog

Lakelet supports these catalogs under the top-level `catalog` mapping, where
each key is the unique catalog name used in SQL and `type` selects the catalog
implementation:

- [HMS](hms.md) (`type: hms`)
- [Glue](glue.md) (`type: glue`)
- [Paimon FileSystem](paimon-filesystem.md) (`type: paimon-fs`)
- [Iceberg Hadoop](iceberg-hadoop.md) (`type: iceberg-hadoop`)
- [Iceberg REST](iceberg-rest.md) (`type: iceberg-rest`)
- [TPC-H](tpch.md) (`type: tpch`)
- [TPC-DS](tpcds.md) (`type: tpcds`)

Configure object-store credentials separately under the top-level
[storage](../storage.md) section; Lakelet automatically matches table locations
against configured `scopes` prefixes.

TPC-H and TPC-DS provide generated, read-only data and require no external storage.

## Multiple Catalogs

Add one entry per catalog under `catalog`:

```yaml
catalog:
  hms_dev:
    type: hms
    metastore-uri: "127.0.0.1:9083"

  hms_prod:
    type: hms
    metastore-uri: "hms.example.com:9083"

  paimon_lake:
    type: paimon-fs
    warehouse: "s3://bucket/warehouse"
```
