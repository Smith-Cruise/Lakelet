---
icon: lucide/folder-tree
---

# Paimon FileSystem

Use `type: paimon-fs` under `catalog` to connect to a
[Paimon filesystem catalog](https://paimon.apache.org/docs/master/concepts/catalog/):
a warehouse directory that stores all metadata directly on the filesystem,
without a metastore service.

| Option | Type | Required | Description |
| --- | --- | --- | --- |
| `type` | String | Yes | Must be `paimon-fs`. |
| `warehouse` | String | Yes | Warehouse root path, e.g. `s3://bucket/warehouse` or `file:///data/warehouse`. |

```yaml
storage:
  prod_s3:
    type: s3
    region: "us-east-1"
    access-key: "access-key"
    secret-key: "secret-key"
    scopes:
      - "s3://bucket/"

catalog:
  paimon_prod:
    type: paimon-fs
    warehouse: "s3://bucket/warehouse"
```

A local warehouse uses a `file://` URI:

```yaml
catalog:
  paimon_local:
    type: paimon-fs
    warehouse: "file:///data/paimon/warehouse"
```

The warehouse follows the Paimon filesystem catalog layout: each database is a
`<database>.db` directory under the warehouse, and each table a directory
beneath it (`warehouse/<database>.db/<table>`). Databases and tables are
discovered by listing those directories, so `show schemas` reports every
`*.db` directory — including non-Paimon ones.
