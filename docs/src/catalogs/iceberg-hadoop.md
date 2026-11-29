---
icon: lucide/database
---

# Iceberg Hadoop

Use a warehouse directory to create, drop, query and append to Iceberg tables.
Each table has one writer at a time, including writes from other applications.

```toml
[[catalog.iceberg-hadoop]]
name = "lake"
warehouse = "file:///tmp/lakelet-warehouse"
```

Both `name` and `warehouse` are required. Use an absolute local path or a
`file:///`, `s3://`, `s3a://`, `oss://` or `hdfs://` URI. For an object store,
configure credentials and endpoints using the usual
[storage options](../storage.md).

```toml
[[catalog.iceberg-hadoop]]
name = "s3_lake"
warehouse = "s3://my-bucket/warehouse"
s3-storage = { region = "us-east-1" }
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
