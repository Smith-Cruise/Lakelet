---
icon: lucide/database
---

# Iceberg Hadoop

Use `type: iceberg-hadoop` under `catalog` to create, drop, query, and append
to Iceberg tables stored directly in a warehouse directory.
Each table has one writer at a time, including writes from other applications.

```yaml
catalog:
  lake:
    type: iceberg-hadoop
    warehouse: "file:///tmp/lakelet-warehouse"
```

`warehouse` is required. Use an absolute local path or a
`file:///`, `s3://`, `s3a://`, `oss://`, or `hdfs://` URI. For an object store,
configure credentials and endpoints under top-level
[storage](../storage.md).

```yaml
storage:
  lake_s3:
    type: s3
    region: "us-east-1"
    scopes:
      - "s3://my-bucket/"

catalog:
  s3_lake:
    type: iceberg-hadoop
    warehouse: "s3://my-bucket/warehouse"
```

```sql
CREATE SCHEMA lake.sales;
CREATE TABLE lake.sales.orders (id BIGINT, amount DECIMAL(10, 2));
INSERT INTO lake.sales.orders VALUES (1, 12.50);
SELECT * FROM lake.sales.orders;
```

New tables are unpartitioned and default to Iceberg. For example,
`lake.sales.orders` is stored under `sales/orders/` in the warehouse.
Reopen the same warehouse to continue querying or appending to its tables.
